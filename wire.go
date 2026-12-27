package engine

import (
	"encoding/binary"
	"errors"
	"io"
	"net"

	core "github.com/virtual-db/vdb-core"
)

type addr struct {
	b uint32
	o uint16
}

func (a addr) before(b addr) bool { return a.b < b.b || a.b == b.b && a.o < b.o }

func (a addr) bytes() []byte {
	return binary.BigEndian.AppendUint16(binary.BigEndian.AppendUint32(nil, a.b), a.o)
}

type rd struct{ b []byte }

func (r *rd) u8() byte    { v := r.b[0]; r.b = r.b[1:]; return v }
func (r *rd) u16() uint16 { v := binary.BigEndian.Uint16(r.b); r.b = r.b[2:]; return v }
func (r *rd) u32() uint32 { v := binary.BigEndian.Uint32(r.b); r.b = r.b[4:]; return v }
func (r *rd) u64() uint64 { v := binary.BigEndian.Uint64(r.b); r.b = r.b[8:]; return v }
func (r *rd) addr() addr  { return addr{r.u32(), r.u16()} }
func (r *rd) val() core.Value {
	n := int32(r.u32())
	if n < 0 {
		return core.Value{Null: true}
	}
	v := append([]byte{}, r.b[:n]...)
	r.b = r.b[n:]
	return core.Value{B: v}
}
func (r *rd) str() string { return string(r.val().B) }
func (r *rd) row(n int) core.Row {
	out := make(core.Row, n)
	for i := range out {
		out[i] = r.val()
	}
	return out
}

type wr struct{ b []byte }

func (w *wr) u8(v byte) *wr      { w.b = append(w.b, v); return w }
func (w *wr) u32(v uint32) *wr   { w.b = binary.BigEndian.AppendUint32(w.b, v); return w }
func (w *wr) raw(p []byte) *wr   { w.b = append(w.b, p...); return w }
func (w *wr) bytes(p []byte) *wr { return w.u32(uint32(len(p))).raw(p) }
func (w *wr) str(s string) *wr   { return w.bytes([]byte(s)) }
func (w *wr) row(r core.Row) *wr {
	for _, v := range r {
		if v.Null {
			w.u32(0xFFFFFFFF)
		} else {
			w.bytes(v.B)
		}
	}
	return w
}

// answers writes frames to vdb.so.
type answers struct {
	c    net.Conn
	room []byte
}

func (a *answers) send(kind byte, body []byte) error {
	b := append(binary.BigEndian.AppendUint32(a.room[:0], uint32(len(body)+1)), kind)
	a.room = b
	if len(body) > 4096 { // not worth a copy
		_, err := (&net.Buffers{b, body}).WriteTo(a.c)
		return err
	}
	a.room = append(b, body...)
	_, err := a.c.Write(a.room)
	return err
}

func recv(c io.Reader) ([]byte, error) {
	var h [4]byte
	if _, err := io.ReadFull(c, h[:]); err != nil {
		return nil, err
	}
	b := make([]byte, binary.BigEndian.Uint32(h[:]))
	_, err := io.ReadFull(c, b)
	return b, err
}

// errAborted says the client's session gave the request up during a storage
// step: a cancel, a deadlock, a lock timeout. vdb.so reports the real error.
var errAborted = errors.New("the session gave the request up")
