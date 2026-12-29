package engine

import (
	"fmt"
	"sort"
	"strings"
	"sync/atomic"
	"time"

	core "github.com/virtual-db/vdb-core"
)

// steps are what the engine asks of the client's PostgreSQL session. Those it
// needs an answer to are a message to vdb.so while a request is worked on. The
// others are listed in the answer to the request, and vdb.so carries them out
// in order once it has it. If one fails, so does the client's statement.
type steps struct{ s *sess }

// later lists a step in the answer to the running request.
func (st steps) later(w *wr) {
	st.s.rest = append(st.s.rest, w.b)
}

// answer adds the listed steps to the answer w.
func (st steps) answer(w *wr) *wr {
	w.u32(uint32(len(st.s.rest)))
	for _, b := range st.s.rest {
		w.raw(b)
	}
	st.s.rest = nil
	return w
}

func (s *sess) steps() steps { return steps{s} }

// tally counts one kind of message, and the time until its answer.
type tally struct{ n, ns atomic.Int64 }

func (t *tally) add(from time.Time) { t.n.Add(1); t.ns.Add(int64(time.Since(from))) }

// Counted since the program started: requests from vdb.so (their time includes
// the two below), steps sent to it by kind, and reads of the Source.
var (
	requests, reads tally
	stepsSent       [256]tally
)

// counters lists them as "name=count/nanoseconds", for vdb_requests().
func counters() string {
	out := []string{}
	put := func(name string, t *tally) { out = append(out, fmt.Sprintf("%s=%d/%d", name, t.n.Load(), t.ns.Load())) }
	for c := range stepsSent {
		if stepsSent[c].n.Load() > 0 {
			put("step_"+string(rune(c)), &stepsSent[c])
		}
	}
	sort.Strings(out)
	put("requests", &requests)
	put("source", &reads)
	return strings.Join(out, " ")
}

func (st steps) do(w *wr) (*rd, error) {
	defer stepsSent[w.b[0]].add(time.Now())
	if err := st.s.answers.send('c', w.b); err != nil {
		return nil, err
	}
	b, ok := <-st.s.replies
	if !ok || b[0] == 'e' {
		return nil, errAborted
	}
	return &rd{b[1:]}, nil
}

func (st steps) flag(w *wr) (bool, error) {
	r, err := st.do(w)
	if err != nil {
		return false, err
	}
	return r.u8() == 1, nil
}

func op(c byte) *wr { return (&wr{}).u8(c) }

// identity tells vdb.so which columns a Source row's key is made of: a row of
// VDB's own that holds them hides it too.
func (st steps) identity(w *wr) *wr {
	var at []int
	if t := st.s.table; t.mirrored {
		at = t.identityAt()
	}
	w.u32(uint32(len(at)))
	for _, i := range at {
		w.u32(uint32(i))
	}
	return w
}

// hidden reports which Source rows a visible change stands in for (Touched),
// or a row of VDB's that holds their key (Held, with that row's image in By).
func (st steps) hidden(keys []core.SourceKey) ([]core.Verdict, error) {
	w := st.identity(op('h')).u32(uint32(len(keys)))
	for _, k := range keys {
		w.bytes(k)
	}
	r, err := st.do(w)
	if err != nil {
		return nil, err
	}
	out := make([]core.Verdict, len(keys))
	for i := range out {
		switch r.u8() {
		case hiddenByChange:
			out[i].Touched = true
		case hiddenByKey:
			out[i].Held, out[i].By = true, st.s.table.image(r.row(len(st.s.table.cols)))
		}
	}
	return out, nil
}

// Why vdb.so says a Source row is hidden.
const (
	hiddenByChange = 1
	hiddenByKey    = 2 // followed by the row of VDB's that holds the key
)

// hiddenKeys returns every key a visible change stands in for; all: a TRUNCATE
// or a DELETE of every row hides the whole table; not ok: there are more than most.
func (st steps) hiddenKeys(most int) (keys []core.SourceKey, all, ok bool, err error) {
	r, err := st.do(st.identity(op('k')).u32(uint32(most)))
	if err != nil {
		return nil, false, false, err
	}
	kind, n := r.u8(), r.u32()
	if kind != 0 {
		return nil, kind == 1, kind == 1, nil
	}
	had := map[string]bool{}
	for ; n > 0; n-- {
		if k := r.val().B; !had[string(k)] {
			had[string(k)] = true
			keys = append(keys, k)
		}
	}
	return keys, false, true, nil
}

// newRow sends the row, or says that it is the one PostgreSQL already has.
func (st steps) newRow(w *wr, row core.Row) *wr {
	if same(row, st.s.given) {
		return w.u8(1)
	}
	st.s.given = nil // PostgreSQL's row is not the one stored
	return w.u8(0).row(row)
}

func same(a, b core.Row) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i].Null != b[i].Null || string(a[i].B) != string(b[i].B) {
			return false
		}
	}
	return true
}

func (st steps) insert(row core.Row) error {
	if b := st.s.batch; b != nil {
		return b.stored(row)
	}
	st.later(st.newRow(op('i'), row))
	return nil
}

func (st steps) change(c byte, old *core.RowRef) *wr {
	src := byte(0)
	if old.Origin == core.OriginSource {
		src = 1
	}
	return op(c).u8(src).bytes(old.SourceKey).u8(byte(st.s.strength)).raw(old.PK.Raw)
}

func (st steps) replace(old *core.RowRef, row core.Row) error {
	if b := st.s.batch; b != nil {
		return b.stored(row)
	}
	st.later(st.newRow(st.change('u', old), row))
	return nil
}

func (st steps) remove(old *core.RowRef) error {
	if st.s.batch != nil {
		return nil // removed already
	}
	st.later(st.change('d', old))
	return nil
}

func (st steps) truncate() error {
	if !st.s.table.mirrored {
		return nil // PostgreSQL has emptied it already
	}
	_, err := st.do(op('t').u8(map[bool]byte{true: 1}[st.s.deleting]))
	return err
}

// lockIdentity locks the identity of a Source row, whether or not a row is
// stored for it. False: not available, and w said not to wait.
func (st steps) lockIdentity(k core.SourceKey, s strength, w waitPolicy) (bool, error) {
	return st.flag(lockStep(k, s, w))
}

func lockStep(k core.SourceKey, s strength, w waitPolicy) *wr {
	return op('l').bytes(k).u8(byte(s)).u8(byte(w))
}

func unlockStep(k core.SourceKey, s strength) *wr { return op('n').bytes(k).u8(byte(s)) }

func (st steps) unlockIdentity(k core.SourceKey, s strength) error {
	_, err := st.do(unlockStep(k, s))
	return err
}

// lockEveryIdentity locks all Source rows of the table, never waiting.
func (st steps) lockEveryIdentity(s strength) (bool, error) {
	return st.flag(op('a').u8(byte(s)))
}

// findTouched returns the newest change of a Source row, other transactions'
// running ones included.
func (st steps) findTouched(k core.SourceKey) (touch, error) {
	r, err := st.do(op('f').bytes(k).u8(1))
	if err != nil {
		return touch{}, err
	}
	return r.touch(), nil
}

// findAllTouched is findTouched for many Source rows of one table.
func (st steps) findAllTouched(t *table, keys []core.SourceKey) ([]touch, error) {
	w := op('g').u32(t.oid).u32(uint32(len(keys)))
	for _, k := range keys {
		w.bytes(k)
	}
	r, err := st.do(w)
	if err != nil {
		return nil, err
	}
	out := make([]touch, len(keys))
	for i := range out {
		out[i] = r.touch()
	}
	return out, nil
}

// touch reads what vdb.so found out about a Source row.
func (r *rd) touch() touch {
	t := touch{state: touchState(r.u8()), strength: strength(r.u8()), owner: r.u32()}
	t.address = append(t.address, r.b[:10]...) // the new version's address and the command that made it
	r.b = r.b[10:]
	return t
}

// waitFor waits until the transaction that made the change has ended.
func (st steps) waitFor(t touch) error {
	_, err := st.do(op('w').u32(t.owner))
	return err
}

// lockStored locks a stored row PostgreSQL's own way. False: it was changed.
func (st steps) lockStored(ref core.RowRef, s strength, w waitPolicy) (bool, error) {
	return st.flag(op('s').raw(ref.PK.Raw).u8(byte(s)).u8(byte(w)))
}
