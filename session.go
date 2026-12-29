package engine

import (
	"bufio"
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"log"
	"math"
	"net"
	"sort"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	core "github.com/virtual-db/vdb-core"
)

// sess serves one PostgreSQL session: one request at a time, storage steps nested in it.
type sess struct {
	c       net.Conn
	id      uint64
	pid     uint32 // of its PostgreSQL process
	db      string
	user    string
	core    core.Session
	src     *pgx.Conn
	ctx     context.Context
	replies chan []byte

	begun    bool
	perTx    bool
	readOnly bool
	stmt     uint64

	pages    []kept // the Source rows this statement was given; see place
	recent   []kept
	ordered  map[core.TableID][]kept
	seen     map[place]given
	table    *table
	given    core.Row // the new row as PostgreSQL has it
	strength strength
	rest     [][]byte        // steps for the answer to the running request
	merging  *core.StoredRow // the stored row vdb.records.merged is about to see
	unhide   bool            // the scan is for one row by its address, hidden or not

	expiry expiry
	idents identityLocks
	marks  []mark // one per savepoint
	ddl    *ddl   // tables this transaction has changed, see tables.go

	// waiting for PostgreSQL, see outcome.go
	reqs      chan []byte
	undone    []byte         // the request that said so: it is served next
	open      *openWrite     // the write in vdb-core's pipeline
	unsettled []func() error // a batch's writes, once vdb.so says that they stand
	approved  bool           // PostgreSQL has been told to go ahead with the commit

	// reading the Source
	whole    bool   // the next scan is read at once
	want     *want  // what the next scan needs of each row; nil: everything
	opened   *pager // by the last scan
	fetching *pager // whose next page is on its way
	cursors  int
	scans    map[uint32]*openScan
	lastScan uint32

	answers   answers
	out       []byte        // the last answer, for its room
	untouched bool          // the running request is about a table of which no Source row has ever been changed
	idle      chan struct{} // closed when the Source has ended the last snapshot
	begin     bool          // the next query begins one
	deleting  bool          // vdb-core is told to delete every row, not to truncate
	unclosed  string        // CLOSE statements that go with the next query

	hiddenKeys []core.SourceKey // of the table being counted
	batch      *batch           // the writes being worked on, when vdb.so has stored them already
}

// openScan is a scan vdb.so has not read to its end.
type openScan struct {
	h    core.ScanHandle
	p    *pager
	t    *table
	keep keeping

	untouched bool // no Source row has ever been changed
}

// keeping says which rows of a scan the statement may come back to.
type keeping byte

const (
	keepRecent keeping = iota // the one it is working on
	keepAll                   // any: they wait in a sort or a hash table first
	keepNone
	keepPart // none: vdb.so knows which rows they were, and needs no more to delete them
)

// mark is what a savepoint goes back to: the count of locked Source rows and the changed tables.
type mark struct {
	name string
	ids  identityLocks
	ddl  ddl
}

func serve(c net.Conn) {
	b, err := recv(c)
	if err != nil {
		return
	}
	r := &rd{b[1:]}
	pid := r.u32()
	s := &sess{pid: pid, c: c, id: ids.Add(1), db: r.str(), user: r.str(), replies: make(chan []byte), ctx: context.Background()}
	answers := &s.answers
	answers.c = c
	defer c.Close()
	var f *front
	if token := r.u32(); token != 0 { // a client's login
		v, ok := fronts.Load(token)
		if !ok {
			_ = answers.send(refused, (&wr{}).str("this client is not connected to VDB").b)
			return
		}
		f = v.(*front)
		from := f.addr
		if err := api.ConnectionOpened(s.id, s.user, from); err != nil {
			_ = answers.send(refused, (&wr{}).str(err.Error()).b)
			return
		}
		defer api.ConnectionClosed(s.id, s.user, from)
	}
	sessions.Store(s.id, s)
	defer sessions.Delete(s.id)
	cs, err := api.OpenSession(core.SessionInfo{ConnID: s.id, Account: s.user})
	if err != nil {
		log.Print(err)
		return
	}
	s.core = cs
	wants := byte(0)
	if handled("vdb.records.merged", "build_context", "transform", "emit") {
		wants |= wantsMerged
	}
	for _, op := range []string{"insert", "update", "delete", "truncate"} {
		if handled("vdb.write."+op, "apply", "emit") {
			wants |= wantsWrites
		}
	}
	if config.DeltaMaxBytes > 0 {
		wants |= wantsSizes
	}
	if f != nil {
		f.sess.Store(s) // before PostgreSQL can be ready for a statement
	}
	if answers.send(wants, nil) != nil {
		return
	}
	reqs := make(chan []byte)
	s.reqs = reqs
	var cancel atomic.Pointer[struct {
		no   uint32
		stop context.CancelFunc
	}]
	go func() { // the only reader: a cancel must get through while a request runs
		defer close(reqs)
		defer close(s.replies)
		in := bufio.NewReader(c)
		for {
			b, err := recv(in)
			if err != nil {
				if p := cancel.Load(); p != nil {
					p.stop()
				}
				return
			}
			switch b[0] {
			case 'r', 'e':
				s.replies <- b
			case 'X':
				if p := cancel.Load(); p != nil && p.no == (&rd{b[1:]}).u32() {
					p.stop()
				}
			default:
				// Known to the reader before the next frame, a cancel, is read.
				ctx, stop := context.WithCancel(context.Background())
				no := uint32(0)
				if len(b) >= 5 {
					no = (&rd{b[1:]}).u32()
				}
				cancel.Store(&struct {
					no   uint32
					stop context.CancelFunc
				}{no, stop})
				s.ctx = ctx
				reqs <- b
			}
		}
	}()
	// A client that leaves does not wait for answers. What it did before still
	// counts, so a failed send ends nothing here; the reader sees the end.
	for b, ok := s.request(); ok; b, ok = s.request() {
		s.serve(b)
	}
	_ = s.core.End()
	s.ddlEnd(false)
	s.ended()
	if s.src != nil {
		s.settled()
		_ = s.src.Close(context.Background())
	}
}

// What the first answer to vdb.so says: which pipelines have handlers, so that
// it asks only then, or that a handler refused the client.
const (
	wantsMerged = 1
	refused     = 4
	wantsWrites = 8 // may refuse a write that is stored already
	wantsSizes  = 16
)

// place and given: the Source rows the running statement was given. pages are
// all rows of scans it may come back to at any time, recent the last ones of
// the others. Once one of pages is asked for, they go to ordered or to seen.
// ordered finds a row by halving, which takes no memory of its own: a table's
// pages whose addresses only go up, as in a scan of the whole table. seen has
// the rows of the others by address, and those the statement has changed.
type place struct {
	t core.TableID
	a addr
}
type kept struct {
	t core.TableID
	b core.Batch

	at map[addr]int // made when a row is asked for
}

// address is that of row i, counted from the end if i is negative.
func (k *kept) address(i int) addr {
	if i < 0 {
		i += len(k.b.Refs)
	}
	return rawAddr(k.b.Refs[i].PK.Image)
}

// goesUp says whether each address is higher than the one before it.
func (k *kept) goesUp() bool {
	for i := 1; i < len(k.b.Refs); i++ {
		if !k.address(i - 1).before(k.address(i)) {
			return false
		}
	}
	return len(k.b.Refs) > 0
}

type given struct {
	row core.Row
	ref core.RowRef
}

// forget lets go of the rows of the last statement.
func (s *sess) forget() { s.pages, s.ordered, s.recent, s.seen = nil, nil, nil, nil }

func (s *sess) stmtBegin() error {
	s.scans = nil // vdb-core closed them
	s.forget()
	scope := core.PerStatement
	if s.perTx {
		scope = core.PerTransaction
	}
	return s.core.StmtBegin(core.StmtContext{Snapshot: scope, ReadOnly: s.readOnly})
}

// reply answers a request.
func (s *sess) reply(out *wr, err error) {
	if err != nil {
		code, msg := "XX000", err.Error()
		var pe *pgconn.PgError
		if errors.As(err, &pe) {
			code, msg = pe.Code, pe.Message
		}
		var ce *core.Error
		if errors.As(err, &ce) {
			switch ce.Code {
			case core.ErrDeltaFull:
				code = "53400" // configuration_limit_exceeded
			case core.ErrLockMemory:
				code = "53200" // out_of_memory
			}
		}
		_ = s.answers.send('E', (&wr{}).str(code).str(msg).b)
		return
	}
	if out == nil {
		out = &wr{}
	}
	_ = s.answers.send('O', out.b)
	if s.out = out.b; cap(s.out) > 1<<20 {
		s.out = nil
	}
}

func (s *sess) handle(kind byte, r *rd) (w *wr, err error) {
	defer func() {
		if x := recover(); x != nil {
			no, ok := x.(refusal)
			if !ok {
				panic(x)
			}
			w, err = nil, no.error
		}
	}()
	w = &wr{s.out[:0]}
	s.rest = nil
	defer requests.add(time.Now())
	// ── transactions ──
	switch kind {
	case 'B':
		s.perTx, s.readOnly, s.stmt, s.begun = r.u8() == 1, r.u8() == 1, 0, true
		s.idents, s.marks = identityLocks{}, nil
		waits := byte(0)
		if handled("vdb.transaction.commit", "build_context", "apply", "emit") {
			waits = 1
		}
		return w.u8(waits), s.stmtBegin()
	case 's':
		name := strconv.Itoa(int(r.u32()))
		s.marks = append(s.marks, mark{name, s.idents.copyOf(), s.ddlMark()})
		return w, s.core.Savepoint(name)
	case 'q':
		name := strconv.Itoa(int(r.u32()))
		s.unmark(name)
		return w, s.core.Release(name)
	case 'a':
		name := strconv.Itoa(int(r.u32()))
		if m := s.unmark(name); m != nil {
			s.idents = m.ids
			s.ddlBack(m.ddl)
		}
		s.unsettled = nil
		quiet(s.core.RollbackTo(name))
		quiet(s.core.Release(name))
		return w, nil
	case 'C':
		s.begun = false
		return w, s.commit()
	case 'A':
		s.begun = false
		s.unsettled = nil
		quiet(s.core.Rollback())
		s.ddlEnd(false)
		s.forget()
		return w, nil
	case 'Z':
		s.ddlEnd(true) // vdb-core had nothing to publish, so its commit did not wait for this
		s.forget()
		return w, nil
	case 'V':
		return w, s.tell()
	case 'y':
		q := core.QueryInfo{Query: r.str(), Database: s.db, Account: s.user, Duration: time.Duration(r.u64()) * time.Microsecond}
		q.RowsAffected, q.RowsSent, q.ErrorCode = int64(r.u64()), int64(r.u64()), errorNumber(r.str())
		if n := r.u32(); n > 0 {
			api.Emit("vdb.limit.reached", map[string]any{"ConnectionID": s.id, "Limit": "lock", "Value": n})
		}
		api.QueryCompleted(s.id, q)
		return w, nil
	case 'z':
		oid := r.u32()
		sizes.set(tableKey{s.db, oid}, r.u64())
		return w, nil
	}
	_ = r.u32()
	if at := r.u64(); at != s.stmt {
		if s.stmt != 0 {
			if err := s.core.StmtEnd(); err != nil {
				return nil, err
			}
			if err := s.stmtBegin(); err != nil {
				return nil, err
			}
		}
		s.stmt = at
	}
	if kind == 'Q' {
		return w.str(counters()), nil
	}
	if kind == 'W' {
		return w, s.writeBatch(w, r, r.u8() == 1)
	}
	switch kind {
	case 'd':
		return w, s.defined(r)
	case 'u':
		return w, s.dropped(tableKey{s.db, r.u32()})
	case 'v':
		return w, s.droppedDatabase(r.str())
	case 'j':
		s.object(r)
		return w, nil
	}
	t := s.tableOf(r)
	if debug {
		log.Printf("%d %c %s mirrored=%v", s.id, kind, t.name, t.mirrored)
	}
	s.table = t
	n := len(t.cols)
	switch kind {
	case 'l':
		return w, nil // the schema copy: tableOf has loaded it
	case 'N':
		rows, pages, err := t.size() // for the planner, so no pipeline
		return w.u32(rows).u32(pages), err
	case 'S':
		for n := r.u32(); n > 0; n-- { // scans that ended early
			s.closeScan(r.u32())
		}
		whole, keep := r.u8() == 1, keeping(r.u8())
		known, wanted := r.u8(), r.want(t)
		if keep == keepPart && readHandlers() {
			keep = keepRecent // a handler sees a row once
		}
		if known == allHidden { // nothing to read, for a plugin either
			return w.u32(0).u8(0).u32(0), nil
		}
		cond := ""
		if r.u8() == 1 {
			cond = r.scanSQL(r.index())
		}
		if !readHandlers() {
			s.want = wanted // a handler may change what a condition is about, and may look at any column
		}
		sc, err := s.openScan(t, cond, whole)
		if err != nil {
			return nil, err
		}
		s.lastScan++
		if s.scans == nil {
			s.scans = map[uint32]*openScan{}
		}
		s.scans[s.lastScan] = sc
		sc.keep, sc.untouched = keep, known == noneTouched
		return s.putPage(w, s.lastScan)
	case 'G':
		return s.putPage(w, r.u32())
	case 'O':
		return s.putTerms(w, t), nil
	case 'c':
		n, err := s.count(t, r.u8() == 1)
		return w.u32(uint32(n >> 32)).u32(uint32(n)), err
	case 'E':
		n, err := s.deleteEvery(t, r.u8() == 1)
		return w.u32(uint32(n >> 32)).u32(uint32(n)), err
	case 'F':
		row, ref, err := s.back(t, r.addr())
		if err != nil || row == nil {
			return w.u8(0), err
		}
		if r.u8() == 1 { // only if it still counts
			if hidden, err := s.steps().hidden([]core.SourceKey{ref.SourceKey}); err != nil || hidden[0].Touched || hidden[0].Held {
				return w.u8(0), err
			}
		}
		s.putRow(w.u8(1), row, *ref)
		return w, nil
	case 'R':
		as := make([]addr, r.u32())
		for i := range as {
			as[i] = r.addr()
		}
		return w, s.backMany(w, t, as)
	case 'm':
		in := r.row(n)
		keep := append(core.Row{}, in...)
		out, err := s.merged(t, in)
		if err != nil {
			return nil, err
		}
		if same(keep, out) {
			return w.u8(1), nil
		}
		return w.u8(0).row(out), nil
	case 'P':
		x := r.index()
		cond := r.probeSQL(x)
		held, err := s.sourceHolds(t, cond, r.u8() == 1)
		if err != nil {
			return nil, err
		}
		if held != keyFree {
			return w.u8(1), nil
		}
		return w.u8(0), nil
	case 'K':
		return w, nil // PostgreSQL withdrew the last insert, a lost INSERT ... ON CONFLICT race
	case 'T':
		return w, s.core.Truncate(t.id)
	case 'I':
		row := r.row(n)
		s.given = append(core.Row{}, row...)
		checks := r.checks()
		s.open = &openWrite{withdrawable: r.u8() == 1, answer: func() (*wr, error) {
			if err := s.answerChecks(w, t, checks); err != nil {
				return nil, err
			}
			return s.steps().answer(w), nil
		}}
		res, err := s.core.Insert(t.id, []core.Row{row}, [][]core.KeyImage{{t.image(row)}})
		if err == nil && len(res) > 0 && res[0].Err != nil {
			err = res[0].Err
		}
		return &wr{}, s.written(err)
	case 'U', 'D':
		return s.modify(kind, t, r)
	case 'L':
		a := r.addr()
		st, w8 := strength(r.u8()), waitPolicy(r.u8())
		row, ref, err := s.back(t, a)
		if err != nil {
			return nil, err
		}
		if row == nil {
			return nil, errors.New("the Source row to lock is gone")
		}
		c, err := s.claim(t, *ref, st, w8, true)
		if err != nil {
			return nil, err
		}
		if c.result == claimed {
			s.putRow(w.u8(0), row, *ref)
			return w, nil
		}
		return s.lost(w, c), nil
	}
	return nil, errors.New("unknown request " + string(kind))
}

// lost tells vdb.so who got to a Source row first.
func (s *sess) lost(w *wr, c claimAnswer) *wr {
	if c.result == claimWouldBlock {
		return w.u8(1)
	}
	return w.u8(2).u8(byte(c.touch.state)).u32(c.touch.owner).raw(c.touch.address)
}

func (s *sess) modify(kind byte, t *table, r *rd) (*wr, error) {
	w := &wr{}
	src := r.u8() == 1
	a := r.addr()
	st := strength(r.u8())
	var old core.Row
	var found *facts
	ref := core.RowRef{Origin: core.OriginDelta}
	if locked := r.u8() == 1; !src {
		found = &facts{locked: locked}
	} else if locked {
		found = &facts{locked: true, strength: st, touch: r.touch()}
	}
	if src {
		row, back, err := s.back(t, a)
		if err != nil {
			return nil, err
		}
		if row == nil {
			return nil, errors.New("the Source row to change is gone")
		}
		s.remember(t, a, given{row, *back})
		old, ref = row, *back
		ref.PK = core.Key{Image: core.KeyImage(ref.SourceKey), Raw: a.bytes()}
	} else {
		old = r.row(len(t.cols))
		ref.PK = core.Key{Raw: a.bytes(), Image: t.image(old)}
		if t.mirrored {
			if k, whole := t.key(old, nil); !whole {
				ref.SourceKey = k
			}
		}
	}
	var row core.Row
	var checks []check
	if kind == 'U' {
		row = r.row(len(t.cols))
		s.given = append(core.Row{}, row...)
		checks = r.checks()
		if src {
			st = keepsKey(ref.SourceKey)
			for i := range row {
				if t.uk[i] && !same(row[i:i+1], old[i:i+1]) {
					st = changeKey
				}
			}
		}
	}
	s.strength = st
	c, err := s.claimToChange(t, ref, st, found)
	if err != nil {
		return nil, err
	}
	if c.result != claimed {
		if !src {
			return w.u8(1), nil
		}
		return s.lost(w, c), nil
	}
	s.open = &openWrite{answer: func() (*wr, error) {
		s.unclaim(t, ref, st)
		w.u8(0)
		if kind == 'U' {
			if err := s.answerChecks(w, t, checks); err != nil {
				return nil, err
			}
		}
		return s.steps().answer(w), nil
	}}
	if kind == 'U' {
		err = s.core.Update(t.id, ref, row, []core.KeyImage{t.image(row)})
	} else {
		err = s.core.Delete(t.id, ref)
	}
	return &wr{}, s.written(err)
}

// putRow sends a Source row: its address, its identity, the lock vdb.so takes
// before it asks for a change that keeps the unique keys, and its values.
func (s *sess) putRow(w *wr, row core.Row, ref core.RowRef) {
	st := byte(keepsKey(ref.SourceKey))
	w.raw(ref.PK.Image).bytes(ref.SourceKey).u8(st).row(row)
}

// check is what a write says about one unique index: the row keeps its key, or
// the condition that finds the new key on the Source.
type check struct {
	kept bool
	cond string
}

func (r *rd) checks() []check {
	out := make([]check, r.u8())
	for i := range out {
		if out[i].kept = r.u8() == 1; !out[i].kept {
			out[i].cond = r.probeSQL(r.index())
		}
	}
	return out
}

// answerChecks answers the Source's half of the unique checks along with a
// write. PostgreSQL uses an answer when it comes to that index, so errors come
// in its own order. keyUnsure makes it ask then, and wait if it has to.
func (s *sess) answerChecks(w *wr, t *table, checks []check) error {
	for _, c := range checks {
		held := keyFree
		var err error
		switch {
		case s.given == nil: // a handler changed the row, so these are not its keys
			held = keyUnsure
		case !c.kept: // a key the row had already is not taken by another
			held, err = s.sourceHolds(t, c.cond, false)
		}
		if err != nil {
			return err
		}
		w.u8(byte(held))
	}
	return nil
}

// openScan starts reading the Source's rows of a table through vdb-core's merge.
func (s *sess) openScan(t *table, pushed string, whole bool) (*openScan, error) {
	s.whole = whole
	h, err := s.core.Scan(core.ScanRequest{Table: t.id, Ordered: true, Columns: t.named(), Pushed: pushed})
	if err != nil {
		return nil, err
	}
	p := s.opened
	s.opened = nil // vdb-core opens none for a table without a Source
	return &openScan{h: h, p: p, t: t}, nil
}

// next returns some more rows; none at the end.
func (s *sess) next(o *openScan) (core.Batch, error) {
	n := max(config.BatchRows, 1000)
	if o.p == nil || o.p.whole {
		n = 1 << 30
	}
	b, err := o.h.Source().Next(n, 0)
	if err != nil && err != io.EOF {
		return b, err
	}
	if len(b.Rows) > 0 {
		switch o.keep {
		case keepAll:
			s.pages = append(s.pages, kept{t: o.t.id, b: b})
		case keepRecent:
			s.keepRecent(kept{t: o.t.id, b: b})
		}
	}
	return b, nil
}

// keepRecent keeps the last few pages, so that what a statement holds does not
// grow with the rows it reads. A row that has gone is read again.
func (s *sess) keepRecent(k kept) {
	s.recent = append(s.recent, k)
	n := 0
	for i := len(s.recent) - 1; i >= 0; i-- {
		n += len(s.recent[i].b.Rows)
		if n > 3*config.BatchRows && len(s.recent)-i > 2 {
			clear(s.recent[:i+1])
			s.recent = s.recent[i+1:]
			return
		}
	}
}

// givenRow finds a row the statement was given.
func (s *sess) givenRow(t *table, a addr) (given, bool) {
	if g, ok := s.seen[place{t.id, a}]; ok {
		return g, true
	}
	if o := s.ordered[t.id]; len(o) > 0 {
		if n := sort.Search(len(o), func(i int) bool { return a.before(o[i].address(0)) }); n > 0 {
			p := &o[n-1]
			i := sort.Search(len(p.b.Refs), func(i int) bool { return !p.address(i).before(a) })
			if i < len(p.b.Refs) && p.address(i) == a {
				return given{p.b.Rows[i], p.b.Refs[i]}, true
			}
		}
	}
	for i := len(s.recent) - 1; i >= 0; i-- {
		p := &s.recent[i]
		if p.t != t.id {
			continue
		}
		if p.at == nil {
			p.at = make(map[addr]int, len(p.b.Rows))
			for i := range p.b.Refs {
				p.at[rawAddr(p.b.Refs[i].PK.Image)] = i
			}
		}
		if i, ok := p.at[a]; ok {
			return given{p.b.Rows[i], p.b.Refs[i]}, true
		}
	}
	return given{}, false
}

// remember keeps a row the statement has changed: a trigger or a foreign key
// may ask for it at the end.
func (s *sess) remember(t *table, a addr, g given) {
	if s.seen == nil {
		s.seen = map[place]given{}
	}
	row := make(core.Row, len(g.row)) // a copy, or it would hold on to its whole page
	for i, v := range g.row {
		row[i] = v
		row[i].B = bytes.Clone(v.B)
	}
	ref := g.ref
	ref.SourceKey, ref.PK.Image = bytes.Clone(ref.SourceKey), bytes.Clone(ref.PK.Image)
	s.seen[place{t.id, a}] = given{row, ref}
}

func (s *sess) closeScan(id uint32) {
	if o := s.scans[id]; o != nil {
		delete(s.scans, id)
		quiet(o.h.Close())
	}
}

// putPage sends the next rows of a scan, and its number if there may be more.
func (s *sess) putPage(w *wr, id uint32) (*wr, error) {
	o := s.scans[id]
	if o == nil {
		return nil, errors.New("the scan is closed")
	}
	s.untouched = o.untouched
	b, err := s.next(o)
	s.untouched = false
	if err != nil {
		s.closeScan(id)
		return nil, err
	}
	w.u32(uint32(len(b.Rows)))
	if o.p != nil && o.p.shape.valuesOnly {
		w.u8(1)
		for _, r := range b.Rows {
			w.row(r)
		}
		b.Refs = nil
	} else {
		w.u8(0)
	}
	for i := range b.Refs {
		s.putRow(w, b.Rows[i], b.Refs[i])
	}
	if len(b.Rows) == 0 || o.p == nil || o.p.over() {
		s.closeScan(id)
		id = 0
	}
	return w.u32(id), nil
}

// index makes the rows of pages findable by address.
func (s *sess) index() {
	for _, p := range s.pages { // most statements never ask
		if o := s.ordered[p.t]; p.goesUp() && (len(o) == 0 || o[len(o)-1].address(-1).before(p.address(0))) {
			if s.ordered == nil {
				s.ordered = map[core.TableID][]kept{}
			}
			s.ordered[p.t] = append(o, p)
			continue
		}
		if s.seen == nil {
			s.seen = map[place]given{}
		}
		for i := range p.b.Rows {
			s.seen[place{p.t, rawAddr(p.b.Refs[i].PK.Image)}] = given{p.b.Rows[i], p.b.Refs[i]}
		}
	}
	s.pages = nil
}

// back returns a Source row again by its address, hidden or not. A row this
// statement has already been given is not read twice: the read pipelines see
// it once.
func (s *sess) back(t *table, a addr) (core.Row, *core.RowRef, error) {
	s.index()
	if g, ok := s.givenRow(t, a); ok {
		return append(core.Row{}, g.row...), &g.ref, nil
	}
	b, err := s.readAgain(t, []addr{a})
	if err != nil || len(b.Rows) == 0 {
		return nil, nil, err
	}
	return b.Rows[0], &b.Refs[0], nil
}

func (s *sess) readAgain(t *table, as []addr) (core.Batch, error) {
	s.unhide = true
	defer func() { s.unhide = false }()
	tids := make([]string, len(as))
	for i, a := range as {
		tids[i] = fmt.Sprintf(`"(%d,%d)"`, a.b, a.o)
	}
	o, err := s.openScan(t, "ctid = ANY ('{"+strings.Join(tids, ",")+"}'::tid[])", true)
	if err != nil {
		return core.Batch{}, err
	}
	defer o.h.Close()
	return s.next(o)
}

// backMany is back for many rows; it sends those there are.
func (s *sess) backMany(w *wr, t *table, as []addr) error {
	s.index()
	w.u32(0)
	n := uint32(0)
	var again []addr
	for _, a := range as {
		if g, ok := s.givenRow(t, a); ok {
			s.putRow(w, g.row, g.ref)
			n++
		} else {
			again = append(again, a)
		}
	}
	if len(again) > 0 {
		b, err := s.readAgain(t, again)
		if err != nil {
			return err
		}
		for i := range b.Rows {
			s.putRow(w, b.Rows[i], b.Refs[i])
			n++
		}
	}
	binary.BigEndian.PutUint32(w.b, n)
	return nil
}

// readHandlers reports whether a plugin sees the rows that are read.
func readHandlers() bool {
	return handled("vdb.records.source", "build_context", "transform", "emit") ||
		handled("vdb.records.merged", "build_context", "transform", "emit")
}

// errorNumber puts a SQLSTATE into the number the event has room for. Most
// hold letters and do not fit; they become 65535.
func errorNumber(state string) uint16 {
	if state == "" {
		return 0
	}
	n, err := strconv.ParseUint(state, 10, 16)
	if err != nil {
		return math.MaxUint16
	}
	return uint16(n)
}

func handled(pipeline string, points ...string) bool {
	for _, at := range points {
		if api.HasHandlers(pipeline + "." + at) {
			return true
		}
	}
	return false
}

// count returns how many Source rows count, or -1 if they have to be read.
// vdb-core has the rule: the Source's own count, less the hidden rows it has.
func (s *sess) count(t *table, untouched bool) (int64, error) {
	if readHandlers() {
		return -1, nil
	}
	s.hiddenKeys = nil
	if !untouched {
		keys, all, ok, err := s.steps().hiddenKeys(mostHidden)
		if err != nil || !ok || len(keys) > 0 && !t.keyed() {
			return -1, err
		}
		if all {
			return 0, nil
		}
		s.hiddenKeys = keys
	}
	defer func() { s.hiddenKeys = nil }()
	n, declined, err := s.core.Count(t.id)
	if err != nil || declined {
		return -1, err
	}
	return int64(n), nil
}

// deleteEvery deletes all rows the Source has in one step, and returns how many,
// or -1 if they have to go one by one: a plugin sees each of them, or there are
// too many changed ones to tell the number. vdb.so has locked them all, and
// knows of no change that this statement cannot see. vdb-core treats it as it
// does for MySQL: a TRUNCATE that a rollback undoes.
func (s *sess) deleteEvery(t *table, untouched bool) (int64, error) {
	s.hiddenKeys = nil
	if !untouched {
		keys, all, ok, err := s.steps().hiddenKeys(mostHidden)
		if err != nil || !ok || all || len(keys) > 0 && !t.keyed() {
			return -1, err
		}
		s.hiddenKeys = keys
	}
	s.deleting = true
	defer func() { s.hiddenKeys, s.deleting = nil, false }()
	n, declined, err := s.core.DeleteAll(t.id)
	if err != nil || declined {
		return -1, err
	}
	return int64(n), nil
}

// What vdb.so knows about all of a table's Source rows at once.
const (
	noneTouched = 1
	allHidden   = 2
)

// mostHidden is how many hidden rows a count corrects for. With more, reading
// the rows is as fast.
const mostHidden = 20000

func quiet(err error) {
	if err != nil {
		log.Print(err)
	}
}

// merged runs vdb.records.merged on a stored row PostgreSQL is about to return
// itself: vdb-core scans a table that holds only this row.
func (s *sess) merged(t *table, row core.Row) (core.Row, error) {
	s.merging = &core.StoredRow{Row: row, Origin: core.OriginDelta}
	defer func() { s.merging = nil }()
	h, err := s.core.Scan(core.ScanRequest{Table: t.id, Ordered: true, Columns: t.named()})
	if err != nil {
		return nil, err
	}
	defer h.Close()
	b, err := h.Delta().Next(1, 0)
	if err != nil {
		return nil, err
	}
	return b.Rows[0], nil
}

// unmark drops a savepoint and later ones, and returns what it had counted.
func (s *sess) unmark(name string) *mark {
	for i := len(s.marks) - 1; i >= 0; i-- {
		if s.marks[i].name == name {
			m := s.marks[i]
			s.marks = s.marks[:i]
			return &m
		}
	}
	return nil
}
