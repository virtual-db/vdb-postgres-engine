package engine

import (
	"bufio"
	"bytes"
	"crypto/tls"
	"encoding/binary"
	"errors"
	"io"
	"log"
	"net"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

// Clients connect here, and front passes everything on to VDB's PostgreSQL.
// PostgreSQL lets an extension in only after it has parsed a statement, so this
// is the one place where vdb.query.received can come first, as vdb-core's
// contract says: a plugin sees each text just as the client sent it, and what
// it returns is what PostgreSQL gets.
//
// Only two messages of a client matter here, Query and Parse: they carry a
// statement. All others pass unread, logins included. Of PostgreSQL's messages
// only the report of the client's encoding matters.
type front struct {
	token    uint32
	client   net.Conn
	server   net.Conn
	addr     string
	sess     atomic.Pointer[sess]   // known once PostgreSQL has let the client in
	encoding atomic.Pointer[string] // PostgreSQL's name for it
}

var (
	fronts sync.Map // by token
	tokens atomic.Uint32
)

// clientOption hands PostgreSQL the token, and vdb.so gives it back.
const clientOption = "vdb.client"

const (
	protocolSSL    = 80877103
	protocolGSS    = 80877104
	protocolCancel = 80877102

	longestStartup = 10000 // PostgreSQL's own limit
	loginTime      = time.Minute
)

func acceptClients(l net.Listener) error {
	for {
		c, err := l.Accept()
		if errors.Is(err, net.ErrClosed) {
			return nil
		}
		if err != nil {
			return err
		}
		go func() {
			defer c.Close()
			if err := serveClient(c); err != nil && !gone(err) {
				log.Printf("a client: %v", err)
			}
		}()
	}
}

// gone says that one side has left, which is how every connection ends.
func gone(err error) bool {
	var op *net.OpError
	return errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) || errors.Is(err, net.ErrClosed) || errors.As(err, &op)
}

func serveClient(c net.Conn) error {
	_ = c.SetDeadline(time.Now().Add(loginTime))
	c, in, hello, secure, err := greet(c)
	if err != nil {
		return err
	}
	s, err := dialServer()
	if err != nil {
		return err
	}
	defer s.Close()
	if binary.BigEndian.Uint32(hello[4:]) == protocolCancel {
		if _, err := s.Write(hello); err != nil {
			return err
		}
		_, err := io.Copy(io.Discard, s) // PostgreSQL closes it when the cancel is on its way
		return err
	}
	params := startupParams(hello)
	if _, ok := params["replication"]; ok {
		return refuseClient(c, "0A000", "VDB does not offer replication connections")
	}
	if config.Login != nil {
		if err := config.Login(c, in, secure, params); err != nil {
			return err
		}
	}
	_ = c.SetDeadline(time.Time{})
	f := &front{token: tokens.Add(1), client: c, server: s, addr: address(c)}
	fronts.Store(f.token, f)
	defer fronts.Delete(f.token)
	if _, err := s.Write(withToken(hello, f.token)); err != nil {
		return err
	}
	go func() {
		defer c.Close() // ends the loop below
		if err := f.toClient(); err != nil && !gone(err) {
			log.Printf("to a client: %v", err)
		}
	}()
	return f.toServer(in)
}

// greet answers what a client may ask before its startup message, and returns
// that message with the connection to go on with: TLS if the client asked.
func greet(c net.Conn) (net.Conn, *bufio.Reader, []byte, bool, error) {
	in := bufio.NewReaderSize(c, 64<<10)
	secure := false
	if config.ClientTLS != nil {
		// A client of PostgreSQL 17 or later may start TLS at once.
		if b, err := in.Peek(1); err == nil && b[0] == 0x16 {
			t := tls.Server(peeked{c, in}, config.ClientTLS)
			if err := t.Handshake(); err != nil {
				return c, nil, nil, false, err
			}
			c, in, secure = t, bufio.NewReaderSize(t, 64<<10), true
		}
	}
	for {
		b, err := startup(in)
		if err != nil {
			return c, nil, nil, false, err
		}
		switch binary.BigEndian.Uint32(b[4:]) {
		case protocolGSS:
			if _, err := c.Write([]byte{'N'}); err != nil {
				return c, nil, nil, false, err
			}
		case protocolSSL:
			if config.ClientTLS == nil || secure {
				if _, err := c.Write([]byte{'N'}); err != nil {
					return c, nil, nil, false, err
				}
				continue
			}
			if _, err := c.Write([]byte{'S'}); err != nil {
				return c, nil, nil, false, err
			}
			if in.Buffered() > 0 { // sent before TLS: not to be trusted
				return c, nil, nil, false, errors.New("a client sent data before TLS began")
			}
			t := tls.Server(c, config.ClientTLS)
			if err := t.Handshake(); err != nil {
				return c, nil, nil, false, err
			}
			c, in, secure = t, bufio.NewReaderSize(t, 64<<10), true
		default:
			return c, in, b, secure, nil
		}
	}
}

// peeked is a connection whose first bytes have been read into a buffer.
type peeked struct {
	net.Conn
	r *bufio.Reader
}

func (p peeked) Read(b []byte) (int, error) { return p.r.Read(b) }

func dialServer() (net.Conn, error) {
	if strings.HasPrefix(config.Server, "/") {
		return net.Dial("unix", config.Server)
	}
	return net.Dial("tcp", config.Server)
}

// refuseClient sends the error a client gets instead of a session.
func refuseClient(c net.Conn, state, msg string) error {
	body := []byte("SFATAL\x00VFATAL\x00C" + state + "\x00M" + msg + "\x00\x00")
	_, err := c.Write(append(binary.BigEndian.AppendUint32([]byte{'E'}, uint32(len(body)+4)), body...))
	return err
}

// startupParams reads the names and values of a startup message.
func startupParams(b []byte) map[string]string {
	out := map[string]string{}
	rest := b[8:]
	for {
		k, after, _ := bytes.Cut(rest, []byte{0})
		if len(k) == 0 {
			return out
		}
		v, after, _ := bytes.Cut(after, []byte{0})
		out[string(k)] = string(v)
		rest = after
	}
}

func address(c net.Conn) string {
	if a, ok := c.RemoteAddr().(*net.TCPAddr); ok {
		return a.IP.String()
	}
	return "[local]"
}

// startup reads a client's first message, which has no type byte.
func startup(in *bufio.Reader) ([]byte, error) {
	head, err := in.Peek(4)
	if err != nil {
		return nil, err
	}
	n := binary.BigEndian.Uint32(head)
	if n < 8 || n > longestStartup {
		return nil, errors.New("not a client of PostgreSQL")
	}
	b := make([]byte, n)
	_, err = io.ReadFull(in, b)
	return b, err
}

// withToken adds the token to the options of a startup message. It comes last,
// so a client's own setting of it does not count.
func withToken(b []byte, token uint32) []byte {
	set := "-c " + clientOption + "=" + itoa(token)
	out, found := append([]byte{}, b[:8]...), false
	rest := b[8:]
	for {
		k, after, _ := bytes.Cut(rest, []byte{0})
		if len(k) == 0 {
			break
		}
		v, after, _ := bytes.Cut(after, []byte{0})
		if string(k) == "options" {
			v, found = append(append(append([]byte{}, v...), ' '), set...), true
		}
		out = append(append(append(append(out, k...), 0), v...), 0)
		rest = after
	}
	if !found {
		out = append(append(append(append(out, "options"...), 0), set...), 0)
	}
	out = append(out, 0)
	binary.BigEndian.PutUint32(out, uint32(len(out)))
	return out
}

// toServer passes the client's messages on.
func (f *front) toServer(in *bufio.Reader) error {
	out := bufio.NewWriterSize(f.server, 64<<10)
	for {
		if in.Buffered() < 5 {
			if err := out.Flush(); err != nil {
				return err
			}
		}
		head, err := in.Peek(5)
		if err != nil {
			return err
		}
		kind, n := head[0], int64(binary.BigEndian.Uint32(head[1:]))+1
		if n < 5 {
			return errors.New("a message with no length")
		}
		s := f.sess.Load()
		if kind != 'Q' && kind != 'P' || s == nil || !handled("vdb.query.received", "build_context", "intercept", "emit") {
			if err := pass(out, in, n); err != nil {
				return err
			}
			continue
		}
		b := make([]byte, n)
		if _, err := io.ReadFull(in, b); err != nil {
			return err
		}
		if _, err := out.Write(f.received(s, b)); err != nil {
			return err
		}
	}
}

// pass copies n bytes. A message can be longer than what is here of it, and
// than any buffer.
func pass(out *bufio.Writer, in *bufio.Reader, n int64) error {
	if n <= int64(in.Buffered()) {
		b, _ := in.Peek(int(n))
		_, err := out.Write(b)
		_, _ = in.Discard(int(n))
		return err
	}
	_, err := io.CopyN(out, in, n)
	return err
}

// received runs vdb.query.received for a message with a statement and returns
// the message PostgreSQL gets.
func (f *front) received(s *sess, b []byte) []byte {
	from := 5
	if b[0] == 'P' { // the prepared statement's name comes first
		i := bytes.IndexByte(b[from:], 0)
		if i < 0 {
			return b
		}
		from += i + 1
	}
	n := bytes.IndexByte(b[from:], 0)
	if n < 0 {
		return b // PostgreSQL has an error for it
	}
	enc := textOf(f.encoding.Load())
	was := enc.decode(b[from : from+n])
	now, err := api.QueryReceived(s.id, was, s.db)
	if err != nil {
		now = refusedStatement(err.Error())
	}
	if now == was {
		return b
	}
	text := enc.encode(strings.ReplaceAll(now, "\x00", ""))
	out := append(append(append([]byte{}, b[:from]...), text...), b[from+n:]...)
	binary.BigEndian.PutUint32(out[1:], uint32(len(out)-1))
	return out
}

// refusedText marks a statement that vdb.so turns into the error of a refusal.
// PostgreSQL raises it, so that it has its usual effect on the transaction.
const refusedText = "SELECT /* refused by a plugin of VDB */ "

func refusedStatement(msg string) string {
	return refusedText + "E'" + strings.NewReplacer(`\`, `\\`, `'`, `''`, "\x00", "").Replace(msg) + "'"
}

// toClient passes PostgreSQL's messages on.
func (f *front) toClient() error {
	in, out := bufio.NewReaderSize(f.server, 64<<10), bufio.NewWriterSize(f.client, 64<<10)
	for {
		if in.Buffered() < 5 {
			if err := out.Flush(); err != nil {
				return err
			}
		}
		head, err := in.Peek(5)
		if err != nil {
			_ = out.Flush()
			return err
		}
		n := int64(binary.BigEndian.Uint32(head[1:])) + 1
		if n < 5 {
			return errors.New("PostgreSQL sent a message with no length")
		}
		if head[0] == 'S' && n < 1000 { // the value of a setting
			b, err := in.Peek(int(n))
			if err != nil {
				return err
			}
			if v, ok := bytes.CutPrefix(b[5:], []byte("client_encoding\x00")); ok {
				name := string(bytes.TrimSuffix(v, []byte{0}))
				f.encoding.Store(&name)
			}
		}
		if err := pass(out, in, n); err != nil {
			return err
		}
	}
}
