package engine

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"log"
	"math"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/jackc/pgx/v5"
	core "github.com/virtual-db/vdb-core"
)

// refusal is an error that ends the request it is found in.
type refusal struct{ error }

type table struct {
	id       core.TableID
	oid      uint32 // in VDB
	db       string
	def      core.TableDef // for vdb-core's catalog
	name     string        // on the Source: quoted, with its schema
	mirrored bool
	cols     []string     // "" when dropped
	added    []core.Value // what the Source's rows have in a column that only VDB has
	there    []string     // the same columns' names on the Source; "" when only VDB has it
	pk, uk   []bool
	onSource map[string]bool // by the name in VDB, as all that follows
	notNull  bool
	identity map[string]bool   // columns of the Source row's identity; empty: the whole row
	desc     string            // as vdb.so last described it
	types    map[string]string // on the Source, by column
	renamed  bool              // a column has another name on the Source
}

// named lists every column, for the names a handler of the read pipelines is given.
func (t *table) named() core.ColumnSet {
	if !readHandlers() {
		return nil
	}
	all := make(core.ColumnSet, len(t.cols))
	for i := range all {
		all[i] = uint16(i)
	}
	return all
}

// key builds a row's identity: the columns of a unique key the Source has, or
// the whole row and which of the identical rows it is. A row with a NULL in
// the unique key has no key value that identifies it, so it counts as whole.
func (t *table) key(row core.Row, nth []byte) (k core.SourceKey, whole bool) {
	return t.appendKey(nil, t.identityAt(), row, nth)
}

// identityAt lists the columns of the identity.
func (t *table) identityAt() (out []int) {
	for i, c := range t.cols {
		if t.identity[c] {
			out = append(out, i)
		}
	}
	return out
}

func (t *table) appendKey(to []byte, id []int, row core.Row, nth []byte) (k []byte, whole bool) {
	whole = len(id) == 0
	for _, i := range id {
		whole = whole || row[i].Null
	}
	w := &wr{to}
	if !whole {
		w.u8('k')
		for _, i := range id {
			w.bytes(row[i].B)
		}
		return w.b, false
	}
	w.u8('w')
	for i, v := range row {
		if t.cols[i] != "" && (!t.mirrored || t.onSource[t.cols[i]]) {
			w.row(core.Row{v})
		}
	}
	return w.bytes(nth).b, true
}

// ── core.Source: one table at a time, one snapshot, one connection per session ──

type source struct{}

func (source) Reserve(info core.SessionInfo, _ core.StmtContext) (core.SourceSnapshot, error) {
	return &snapshot{s: sessionOf(info)}, nil
}

type snapshot struct{ s *sess }

func (n *snapshot) Start() error {
	s := n.s
	if s.src == nil || s.src.IsClosed() {
		c, err := pgx.Connect(context.Background(), sourceDSN(s.db))
		if err != nil {
			return err
		}
		s.src = c
		// A cursor's plan is for all its rows, and they come in the order on disk.
		if _, err := c.Exec(context.Background(), "SET cursor_tuple_fraction = 1; SET synchronize_seqscans = off"); err != nil {
			return err
		}
	}
	s.begin = true // with the first query
	return nil
}

const beginSQL = "BEGIN ISOLATION LEVEL REPEATABLE READ, READ ONLY; "

// settled waits until the Source has ended the last snapshot.
func (s *sess) settled() {
	if s.idle != nil {
		<-s.idle
		s.idle = nil
	}
}

func (n *snapshot) Close() error {
	n.s.settle()
	if n.s.src == nil || n.s.src.IsClosed() {
		return nil
	}
	if n.s.begin { // nothing was read
		n.s.begin = false
		return nil
	}
	if !n.s.ended() { // it expired
		return nil
	}
	n.s.settled()
	done, c := make(chan struct{}), n.s.src
	n.s.idle = done
	go func() { // the client need not wait for it
		defer close(done)
		if _, err := c.Exec(context.Background(), "ROLLBACK"); err != nil {
			log.Print(err)
		}
	}()
	return nil
}

// keyed reports whether no row of the table can need the whole-row identity.
func (t *table) keyed() bool { return len(t.identity) > 0 && t.notNull }

var (
	metaMu sync.Mutex
	meta   = map[string]*pgx.Conn{}
)

// describe reads what the engine needs to know of a Source table, on a
// connection of its own: a write may come before the session's first read.
func (t *table) describe() error {
	metaMu.Lock()
	defer metaMu.Unlock()
	ctx := context.Background()
	c := meta[t.db]
	// The database may have been dropped and made again since the last use.
	if c == nil || c.IsClosed() || c.Ping(ctx) != nil {
		var err error
		if c, err = pgx.Connect(ctx, sourceDSN(t.db)); err != nil {
			return err
		}
		meta[t.db] = c
	}
	var names, types, id []string
	err := c.QueryRow(ctx, `SELECT coalesce(array_agg(attname::text), '{}'), coalesce(array_agg(quote_ident(nspname) || '.' || quote_ident(typname)), '{}')
		FROM pg_attribute JOIN pg_type y ON y.oid = atttypid JOIN pg_namespace n ON n.oid = typnamespace
		WHERE attrelid = to_regclass($1) AND attnum > 0 AND NOT attisdropped`, t.name).Scan(&names, &types)
	if err != nil {
		return err
	}
	err = c.QueryRow(ctx, `SELECT array_agg(attname::text), bool_and(attnotnull)
		FROM (SELECT indrelid, (indkey::int2[])[0:indnkeyatts - 1] AS key FROM pg_index WHERE indrelid = to_regclass($1) AND indisunique AND indimmediate
			AND indisvalid AND indpred IS NULL AND indexprs IS NULL ORDER BY indisprimary DESC, indexrelid LIMIT 1) x
		JOIN pg_attribute ON attrelid = indrelid AND attnum = ANY (key) HAVING count(*) > 0`, t.name).Scan(&id, &t.notNull)
	if err != nil && err != pgx.ErrNoRows {
		return err
	}
	t.onSource, t.identity = map[string]bool{}, map[string]bool{}
	t.types = map[string]string{}
	here := map[string]string{} // from the name on the Source to the one in VDB
	for i, c := range t.cols {
		if c != "" && t.there[i] != "" {
			here[t.there[i]] = c
		}
	}
	for i, n := range names {
		if c := here[n]; c != "" {
			t.onSource[c], t.types[c] = true, types[i]
		}
	}
	for _, n := range id {
		if here[n] == "" {
			return fmt.Errorf("column %q, which tells the Source's rows of %s apart, was dropped in VDB", n, t.name)
		}
		t.identity[here[n]] = true
	}
	return nil
}

// from is the Source's table, for a FROM clause, with its columns named as in
// VDB: conditions come from VDB's PostgreSQL and use its names. nth adds
// vdb_nth, which tells identical rows apart by their order on disk.
func (t *table) from(alias string, nth bool) string {
	if !t.renamed && !nth {
		return "ONLY " + t.name + " " + alias
	}
	cols := "*"
	if t.renamed {
		var as []string
		for i, c := range t.cols {
			if t.onSource[c] {
				as = append(as, "vdb_s."+pgx.Identifier{t.there[i]}.Sanitize()+" AS "+pgx.Identifier{c}.Sanitize())
			}
		}
		cols = strings.Join(as, ", ")
	}
	if nth {
		cols += ", row_number() OVER (PARTITION BY vdb_s::text ORDER BY ctid) AS vdb_nth"
	}
	return "(SELECT ctid, " + cols + " FROM ONLY " + t.name + " vdb_s) " + alias
}

// size is what the planner is told: the pages of the Source's table, and its
// rows worked out as PostgreSQL does it, from its last statistics and its size
// now. Rows are unknown if it never had any.
func (t *table) size() (rows, pages uint32, err error) {
	metaMu.Lock()
	defer metaMu.Unlock()
	c := meta[t.db]
	if c == nil {
		return 0, 0, nil
	}
	err = c.QueryRow(context.Background(), `SELECT least(CASE WHEN reltuples < 0 OR relpages = 0 AND now > 0 THEN 'infinity'
			WHEN now = 0 THEN 0 ELSE reltuples::float8 / relpages * now END, $2)::int8, now
		FROM pg_class, LATERAL (SELECT pg_relation_size(oid) / current_setting('block_size')::int8 AS now) s
		WHERE oid = to_regclass($1)`, t.name, float64(unknown)).Scan(&rows, &pages)
	if err == pgx.ErrNoRows {
		return 0, 0, nil
	}
	return rows, pages, err
}

// unknown is the number of rows of a table without statistics.
const unknown = math.MaxUint32

// image names a stored row in the change set: its primary key in VDB, or all of it.
func (t *table) image(row core.Row) core.KeyImage {
	w := &wr{}
	for i, v := range row {
		if t.pk[i] {
			w.row(core.Row{v})
		}
	}
	if len(w.b) == 0 {
		w.row(row)
	}
	if len(w.b) == 0 { // a table without columns
		return core.KeyImage{0}
	}
	return w.b
}

// query runs one statement and hands every row to each. The values are valid
// only during the call. Stopping it on the Source must not cost the transaction
// its snapshot, so it runs inside a savepoint.
func (s *sess) query(ctx context.Context, t *table, q string, each func([][]byte)) (err error) {
	rows, bytes, from := 0, 0, time.Now()
	defer func() {
		p := map[string]any{"ConnectionID": s.id, "Digest": "", "Shape": shapeOf(q), "Table": t.def.QualifiedName(), "DurationUs": time.Since(from).Microseconds(), "Rows": rows, "Bytes": bytes, "Error": ""}
		if err != nil {
			p["Error"] = err.Error()
		}
		api.Emit("vdb.source.requested", p)
	}()
	s.settled()
	if s.src == nil || s.src.IsClosed() {
		return errors.New("the connection to the Source is gone")
	}
	if err := s.before(); err != nil {
		return err
	}
	defer func() { s.after(!s.begin) }()
	begin := s.begin
	s.begin = false
	switch {
	case begin: // nothing was read yet, so nothing is lost if it fails
		q = beginSQL + q
	case s.unclosed != "":
		q = "SAVEPOINT v; " + s.unclosed + q + "; RELEASE v"
	default:
		q = "SAVEPOINT v; " + q + "; RELEASE v"
	}
	s.unclosed = ""
	c, over := s.src.PgConn(), make(chan struct{})
	stop := context.AfterFunc(ctx, func() {
		defer close(over)
		_ = c.CancelRequest(context.Background())
	})
	rs := c.Exec(context.Background(), q)
	for rs.NextResult() {
		r := rs.ResultReader()
		for r.NextRow() {
			each(r.Values())
			rows++
			for _, v := range r.Values() {
				bytes += len(v)
			}
		}
		_, _ = r.Close()
	}
	err = rs.Close()
	if !stop() {
		<-over
	}
	if err != nil {
		// A cancel that arrives late may stop this one too.
		undo := "ROLLBACK TO v; RELEASE v"
		if begin {
			undo, s.begin = "ROLLBACK", true
		}
		for i := 0; i < 3; i++ {
			if _, e := c.Exec(context.Background(), undo).ReadAll(); e == nil {
				break
			}
		}
		if ctx.Err() != nil {
			err = ctx.Err()
		}
	}
	return err
}

// shapeOf is the kind of a Source request, for vdb.source.requested.
func shapeOf(q string) string {
	switch {
	case strings.HasPrefix(q, "FETCH"):
		return "page"
	case strings.HasPrefix(q, "SELECT count(*)"):
		return "count"
	case strings.HasPrefix(q, "SELECT n::text"):
		return "exists"
	}
	return "rows"
}

// shape says what each row of a query made by selectSQL holds: first the
// address and the number among identical rows, unless only the values matter,
// then the columns listed.
type shape struct {
	cols       []int
	valuesOnly bool
	added      []int // columns only VDB has
}

// selectSQL is the SELECT of one table's rows.
func (t *table) selectSQL(where, order string, w *want) (string, shape) {
	sh := shape{valuesOnly: w != nil && w.valuesOnly}
	if !t.keyed() && !sh.valuesOnly {
		w = w.everyColumn() // the whole row is its identity
	}
	var out []string
	from := t.from("vdb_t", !t.keyed() && !sh.valuesOnly)
	if !sh.valuesOnly {
		out = []string{"ctid::text AS vdb_ctid", "''"}
		if !t.keyed() {
			out[1] = "vdb_nth::text"
		}
	}
	for i, c := range t.cols {
		switch {
		case c == "" || w != nil && w.cols != nil && !w.cols[i] && (sh.valuesOnly || !t.identity[c]):
		case !t.onSource[c]:
			sh.added = append(sh.added, i)
		default:
			// Named apart from the column, or ORDER BY would sort the text form.
			out = append(out, fmt.Sprintf("%s::text AS vdb_%d", pgx.Identifier{c}.Sanitize(), i))
			sh.cols = append(sh.cols, i)
		}
	}
	q := "SELECT " + strings.Join(out, ", ") + " FROM " + from
	alone := where == "" // the condition of a scan of the whole table
	if w != nil && w.filter != "" {
		if where != "" {
			where += " AND "
		}
		where += "(" + w.filter + ")"
	}
	if where != "" {
		q += " WHERE " + where
	}
	switch {
	case order != "":
		q += " ORDER BY " + order
	case !alone || !t.keyed() && !sh.valuesOnly:
		q += " ORDER BY ctid"
	} // the whole table comes in the order on disk without a sort: see pager.plan
	return q, sh
}

// fetch runs a query made by selectSQL, or a FETCH from its cursor. Rows carry
// their address in Images. The rows of one call share their memory, in pieces
// that grow, because most calls are a lookup of one row.
func (s *sess) fetch(ctx context.Context, t *table, q string, sh shape, expect int) (out core.SourceRows, size int, err error) {
	defer reads.add(time.Now())
	n := len(t.cols)
	var vals []core.Value
	var slab []byte
	piece, some := 256, 1
	room := func(n int) {
		if n > cap(slab)-len(slab) {
			slab = make([]byte, 0, max(piece, n))
			piece = min(4*piece, 64<<10)
		}
	}
	keep := func(b []byte) []byte {
		room(len(b))
		at := len(slab)
		slab = append(slab, b...)
		return slab[at:len(slab):len(slab)]
	}
	id := t.identityAt()
	out.Rows = make([]core.Row, 0, expect)
	if !sh.valuesOnly {
		out.Keys, out.Images = make([]core.SourceKey, 0, expect), make([]core.KeyImage, 0, expect)
	}
	err = s.query(ctx, t, q, func(f [][]byte) {
		if len(vals) < n {
			vals = make([]core.Value, some*n)
			some = min(4*some, 256)
		}
		row := core.Row(vals[:n:n])
		vals = vals[n:]
		for i := range row {
			row[i].Null = true
		}
		first := 2
		if sh.valuesOnly {
			first = 0
		}
		for j, i := range sh.cols {
			if b := f[first+j]; b != nil {
				row[i] = core.Value{B: keep(b)}
				size += len(b)
			}
		}
		for _, i := range sh.added {
			row[i] = t.added[i]
		}
		out.Rows = append(out.Rows, row)
		if sh.valuesOnly {
			return
		}
		long := 1
		for _, i := range id {
			long += 4 + len(row[i].B)
		}
		room(long + 6)
		at := len(slab)
		k, whole := t.appendKey(slab, id, row, f[1])
		if whole {
			out.Keys = append(out.Keys, bytes.Clone(k[at:])) // the room in slab is used again
		} else {
			slab = k
			out.Keys = append(out.Keys, slab[at:len(slab):len(slab)])
		}
		a := parseAddr(f[0])
		room(6)
		at = len(slab)
		slab = binary.BigEndian.AppendUint16(binary.BigEndian.AppendUint32(slab, a.b), a.o)
		out.Images = append(out.Images, slab[at:len(slab):len(slab)])
	})
	if err != nil {
		if config.Debug {
			log.Printf("source: %v: %s", err, q)
		}
		return core.SourceRows{}, 0, err
	}
	return out, size, nil
}

// parseAddr reads "(block,offset)".
func parseAddr(b []byte) addr {
	var n [2]uint32
	i := 0
	for _, c := range b {
		switch {
		case c == ',':
			i = 1
		case c >= '0' && c <= '9':
			n[i] = n[i]*10 + uint32(c-'0')
		}
	}
	return addr{n[0], uint16(n[1])}
}

// read returns every row that matches at once.
func (n *snapshot) read(t *table, where, order string) (core.SourceRows, error) {
	n.s.settle()
	q, sh := t.selectSQL(where, order, nil)
	out, _, err := n.s.fetch(n.s.ctx, t, q, sh, 0)
	return out, err
}

// ── reading in pages ──

// readAheadFrom is the page from which the next one is fetched while the last
// is used. A statement that stops early (LIMIT, EXISTS) asks for nothing extra;
// one that comes back for a second page is reading many rows.
const readAheadFrom = 2

// firstPage is small for the same reason.
const firstPage = 128

type page struct {
	rows core.SourceRows
	size int
	err  error
}

// pager reads a scan through a cursor on the Source, a page at a time, so
// neither side ever holds the whole result.
type pager struct {
	s       *sess
	disk    bool // the rows come in the order on disk
	t       *table
	sql     string
	shape   shape
	whole   bool // everything at once: at most one row, or a scan that may go back
	name    string
	limit   int
	asked   int // rows in the page that is loaded
	pages   int
	expired int             // snapshots of the session that had expired when the cursor was made
	left    core.SourceRows // of the last page
	done    bool            // the Source has no more

	ahead chan page // the page on its way
	stop  context.CancelFunc
	next  *page // it arrived before it was asked for
}

// plan keeps the Source from reading a condition through an index scan when the
// rows must come in the order on disk. A sequential and a bitmap scan give that
// order for free; asking for it would sort every row.
func (p *pager) plan(q string) string {
	if !p.disk {
		return q
	}
	return "SET LOCAL enable_indexscan = off; " + q + "; SET LOCAL enable_indexscan = on"
}

func (p *pager) load(ctx context.Context) page {
	q := p.plan(p.sql)
	if !p.whole {
		p.asked = p.limit
		q = fmt.Sprintf("FETCH %d FROM %s", p.limit, p.name)
		if p.pages == 0 {
			q = p.plan("DECLARE "+p.name+" NO SCROLL CURSOR FOR "+p.sql) + "; " + q
		}
	}
	rows, size, err := p.s.fetch(ctx, p.t, q, p.shape, p.asked)
	return page{rows, size, err}
}

// settle waits until no page is on its way: the session has one connection to
// the Source.
func (s *sess) settle() {
	if p := s.fetching; p != nil {
		p.land()
	}
}

func (p *pager) land() {
	select {
	case g := <-p.ahead:
		p.next = &g
	case <-p.s.ctx.Done():
		p.stop()
		g := <-p.ahead
		p.next = &g
	}
	p.stop()
	p.s.fetching, p.ahead = nil, nil
}

func (p *pager) Next(maxRows int) (core.SourceRows, error) {
	if len(p.left.Rows) == 0 && !p.done {
		if p.ahead != nil {
			p.land()
		}
		var g page
		if p.next != nil {
			g, p.next = *p.next, nil
		} else {
			p.s.settle()
			g = p.load(p.s.ctx)
		}
		if g.err != nil {
			p.done = true
			return core.SourceRows{}, g.err
		}
		if p.pages == 0 {
			p.expired = p.s.expirations()
		}
		p.pages++
		p.left = g.rows
		n := len(g.rows.Rows)
		p.done = p.whole || n < p.asked
		if n > 0 && config.BatchBytes > 0 {
			p.limit = max(1, min(config.BatchRows, config.BatchBytes/(g.size/n+1)))
		}
		if !p.done && config.ReadAhead && p.pages >= readAheadFrom {
			p.s.settle()
			ctx, stop := context.WithCancel(context.Background())
			ch := make(chan page, 1)
			p.ahead, p.stop, p.s.fetching = ch, stop, p
			go func() { ch <- p.load(ctx) }()
		}
	}
	out := p.left
	if maxRows > 0 && len(out.Rows) > maxRows {
		out = core.SourceRows{Rows: out.Rows[:maxRows], Keys: out.Keys[:maxRows], Images: out.Images[:maxRows]}
		p.left = core.SourceRows{Rows: p.left.Rows[maxRows:], Keys: p.left.Keys[maxRows:], Images: p.left.Images[maxRows:]}
		return out, nil
	}
	p.left = core.SourceRows{}
	if p.done {
		return out, io.EOF
	}
	return out, nil
}

// over reports whether every row has been handed out.
func (p *pager) over() bool { return p.done && len(p.left.Rows) == 0 }

func (p *pager) Close() error {
	if p.ahead != nil {
		p.land()
	}
	if !p.whole && p.pages > 0 && p.s.src != nil && !p.s.src.IsClosed() {
		p.s.settle()
		p.whole = true // closed once
		p.s.closeCursor(p.name, p.expired)
	}
	return nil
}

func (n *snapshot) Scan(q core.SourceScan) (core.SourceCursor, error) {
	where, order, _ := strings.Cut(q.Pushed, "\x00")
	t := n.s.tableByID(q.Table)
	n.s.cursors++
	w := n.s.want
	sql, sh := t.selectSQL(where, order, w)
	p := &pager{s: n.s, t: t, disk: where == "" && order == "" && t.keyed() && w != nil && w.filter != "",
		sql: sql, shape: sh, whole: n.s.whole || config.BatchRows == 0,
		name: "vdb_c" + strconv.Itoa(n.s.cursors), limit: min(config.BatchRows, firstPage)}
	n.s.opened, n.s.want = p, nil
	return p, nil
}

func (n *snapshot) ByColumns(core.TableID, core.ColumnSet, []core.Row, core.ColumnSet) (core.SourceCursor, error) {
	return nil, errors.New("engine: VDB for Postgres does not read the Source this way")
}

func (n *snapshot) Lookup(core.TableID, core.IndexID, []core.Key, core.ColumnSet) (core.SourceCursor, error) {
	return nil, errors.New("engine: VDB for Postgres does not read the Source this way")
}

// Exists looks up rows by their identity. Only for tables whose rows all have a key.
func (n *snapshot) Exists(id core.TableID, keys []core.SourceKey) ([]bool, error) {
	t := n.s.tableByID(id)
	var names, conds []string
	for _, c := range t.cols {
		if t.identity[c] {
			names = append(names, c)
		}
	}
	lists := make([][]string, len(names))
	for _, k := range keys {
		r := &rd{k[1:]}
		for i := range names {
			lists[i] = append(lists[i], arrayElement(r.str()))
		}
	}
	args := make([]string, len(names))
	for i, c := range names {
		args[i] = literal("{"+strings.Join(lists[i], ",")+"}") + "::" + t.types[c] + "[]"
		conds = append(conds, fmt.Sprintf("vdb_t.%s = vdb_k.k%d", pgx.Identifier{c}.Sanitize(), i))
	}
	alias := make([]string, len(names))
	for i := range alias {
		alias[i] = fmt.Sprintf("k%d", i)
	}
	out := make([]bool, len(keys))
	n.s.settle()
	err := n.s.query(n.s.ctx, t, "SELECT n::text FROM unnest("+strings.Join(args, ", ")+") WITH ORDINALITY vdb_k("+strings.Join(alias, ", ")+
		", n) WHERE EXISTS (SELECT FROM "+t.from("vdb_t", false)+" WHERE "+strings.Join(conds, " AND ")+")", func(f [][]byte) {
		if i, err := strconv.Atoi(string(f[0])); err == nil {
			out[i-1] = true
		}
	})
	return out, err
}

func (n *snapshot) Count(id core.TableID) (c uint64, err error) {
	n.s.settle()
	t := n.s.tableByID(id)
	bad := n.s.query(n.s.ctx, t, "SELECT count(*)::text FROM ONLY "+t.name, func(f [][]byte) {
		c, err = strconv.ParseUint(string(f[0]), 10, 64)
	})
	if bad != nil {
		err = bad
	}
	return c, err
}

// want is what a scan needs of the Source.
type want struct {
	valuesOnly bool         // which row they belong to does not matter
	cols       map[int]bool // nil: every column
	filter     string       // a condition that PostgreSQL checks again
}

func (w *want) everyColumn() *want {
	if w == nil {
		return nil
	}
	return &want{filter: w.filter}
}

// want reads what vdb.so found in the plan. A condition on a column that only
// VDB has stays there.
func (r *rd) want(t *table) *want {
	list := func() []int {
		out := make([]int, r.u32())
		for i := range out {
			out[i] = int(r.u16())
		}
		return out
	}
	w := &want{valuesOnly: r.u8() == 1}
	if r.u8() == 1 {
		w.cols = map[int]bool{}
		for _, c := range list() {
			w.cols[c] = true
		}
	}
	if f := r.val(); !f.Null {
		w.filter = string(f.B)
		for _, c := range list() {
			if c >= len(t.cols) || !t.onSource[t.cols[c]] {
				w.filter = ""
			}
		}
	}
	return w
}

// ── SQL for an index scan ──

type index struct {
	cols []string
	opts []byte
	pred string
}

func (r *rd) index() index {
	var x index
	for n := r.u32(); n > 0; n-- {
		x.cols = append(x.cols, r.str())
		x.opts = append(x.opts, r.u8())
	}
	x.pred = r.str()
	return x
}

func literal(s string) string {
	s = strings.ReplaceAll(s, "'", "''")
	if strings.Contains(s, `\`) {
		return " E'" + strings.ReplaceAll(s, `\`, `\\`) + "'"
	}
	return "'" + s + "'"
}

var operators = []string{"", "<", "<=", "=", ">=", ">"}

func (r *rd) scanSQL(x index) string {
	back := r.u8() == 1
	conds := []string{}
	if x.pred != "" {
		conds = append(conds, "("+x.pred+")")
	}
	for n := r.u32(); n > 0; n-- {
		c := x.cols[r.u16()]
		switch k := r.u8(); k {
		case 't': // one of these combinations of values
			var cols, lists []string
			for m := r.u8(); m > 0; m-- {
				cols = append(cols, x.cols[r.u16()])
				lists = append(lists, literal(r.str())+"::"+r.str())
			}
			conds = append(conds, "("+strings.Join(cols, ", ")+") IN (SELECT * FROM unnest("+strings.Join(lists, ", ")+"))")
		case 'n':
			conds = append(conds, c+" IS NULL")
		case 'v':
			conds = append(conds, c+" IS NOT NULL")
		case 'f':
			conds = append(conds, "FALSE")
		default:
			o := operators[r.u8()]
			v := literal(r.str()) + "::" + r.str()
			if k == 'a' {
				v = "ANY(" + v + ")"
			}
			conds = append(conds, c+" "+o+" "+v)
		}
	}
	order := make([]string, len(x.cols))
	for i, c := range x.cols {
		desc, first := x.opts[i]&1 != 0, x.opts[i]&2 != 0
		if back {
			desc, first = !desc, !first
		}
		order[i] = c + map[bool]string{false: " ASC", true: " DESC"}[desc] + map[bool]string{false: " NULLS LAST", true: " NULLS FIRST"}[first]
	}
	return strings.Join(conds, " AND ") + "\x00" + strings.Join(order, ", ")
}

func (r *rd) probeSQL(x index) string {
	conds := []string{}
	if x.pred != "" {
		conds = append(conds, "("+x.pred+")")
	}
	for _, c := range x.cols {
		conds = append(conds, c+" = "+literal(r.str())+"::"+r.str())
	}
	return strings.Join(conds, " AND ")
}

func rawAddr(p []byte) addr {
	return addr{binary.BigEndian.Uint32(p), binary.BigEndian.Uint16(p[4:])}
}
