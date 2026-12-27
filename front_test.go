package engine

import (
	"bufio"
	"crypto/tls"
	"encoding/binary"
	"io"
	"net"
	"testing"
)

func startupMessage(code uint32, pairs ...string) []byte {
	b := binary.BigEndian.AppendUint32(make([]byte, 4), code)
	for _, p := range pairs {
		b = append(append(b, p...), 0)
	}
	if len(pairs) > 0 {
		b = append(b, 0)
	}
	binary.BigEndian.PutUint32(b, uint32(len(b)))
	return b
}

func TestWithTokenComesLast(t *testing.T) {
	in := startupMessage(3<<16, "user", "ann", "options", "-c vdb.client=99")
	got := startupParams(withToken(in, 7))
	if got["user"] != "ann" || got["options"] != "-c vdb.client=99 -c vdb.client=7" {
		t.Fatalf("got %q", got)
	}
	if got := startupParams(withToken(startupMessage(3<<16, "user", "ann"), 7)); got["options"] != "-c vdb.client=7" {
		t.Fatalf("got %q", got)
	}
}

func TestLiteralAndSourceDSN(t *testing.T) {
	for in, want := range map[string]string{`a`: `'a'`, `a'b`: `'a''b'`, `a\b`: ` E'a\\b'`} {
		if got := literal(in); got != want {
			t.Errorf("literal(%q) = %s, want %s", in, got, want)
		}
	}
	config.SourceDSN = "host=h"
	if got, want := sourceDSN(`my db's`), `host=h dbname='my db\'s'`; got != want {
		t.Errorf("sourceDSN = %s, want %s", got, want)
	}
}

func TestEncodings(t *testing.T) {
	name := "LATIN1"
	enc := textOf(&name)
	if got := enc.decode([]byte{0xe9}); got != "é" {
		t.Errorf("decode = %q", got)
	}
	if got := enc.encode("é€"); string(got) != "\xe9?" {
		t.Errorf("encode = %q", got)
	}
}

// Data a client sends between SSLRequest and the handshake is refused, and
// without a certificate TLS is declined.
func TestGreetWithoutTLS(t *testing.T) {
	config.ClientTLS = nil
	client, server := net.Pipe()
	defer client.Close()
	hello := startupMessage(3<<16, "user", "ann")
	go func() {
		client.Write(startupMessage(protocolSSL))
		io.ReadFull(client, make([]byte, 1))
		client.Write(hello)
	}()
	_, _, got, secure, err := greet(server)
	if err != nil || secure || string(got) != string(hello) {
		t.Fatalf("greet: %q %v %v", got, secure, err)
	}
}

func TestGreetRefusesEarlyData(t *testing.T) {
	config.ClientTLS = &tls.Config{}
	defer func() { config.ClientTLS = nil }()
	client, server := net.Pipe()
	defer client.Close()
	go func() {
		w := bufio.NewWriter(client)
		w.Write(startupMessage(protocolSSL))
		w.Write([]byte("injected"))
		w.Flush()
	}()
	go io.Copy(io.Discard, client)
	if _, _, _, _, err := greet(server); err == nil {
		t.Fatal("data sent before TLS was accepted")
	}
}
