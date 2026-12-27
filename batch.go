package engine

import (
	"errors"
	"strings"

	core "github.com/virtual-db/vdb-core"
)

// Writes in batches, as vdb-mysql-engine does them: a statement's rows cross to
// Go together, run through vdb-core together, and share one query on the Source
// for each unique index.
//
// PostgreSQL's executor wants the outcome of each row at once, so vdb.so goes
// ahead with the rows whose outcome this engine has settled beforehand (terms)
// and reports them here before anything else happens in the session. A row that
// is refused here fails the statement, and PostgreSQL undoes the batch with it.
// vdb.so fills the next batch meanwhile, and hears of a refusal when it sends it.

// putTerms tells vdb.so what it may go ahead with in one table: rows nobody
// else has touched, and inserts and updates as they are. A handler may change
// or refuse a row before it is stored, so with one attached rows go one by one.
func (s *sess) putTerms(w *wr, t *table) *wr {
	may := byte(8) // every row at once, which is a pipeline of its own
	if config.WriteBatch > 1 {
		for i, op := range []string{"insert", "update", "delete"} {
			if !api.HasHandlers("vdb.write."+op+".build_context") && !api.HasHandlers("vdb.write."+op+".apply") {
				may |= 1 << i
			}
		}
	}
	w.u8(may).u32(uint32(config.WriteBatch)).u32(uint32(config.BatchBytes))
	// The columns that name a stored row's Source row: its identity is locked too.
	var cols []uint32
	if t.mirrored {
		for i, c := range t.cols {
			if t.identity[c] {
				cols = append(cols, uint32(i))
			}
		}
	}
	w.u32(uint32(len(cols)))
	for _, c := range cols {
		w.u32(c)
	}
	return w
}

// batch is what vdb.so has stored and vdb-core is being told of.
type batch struct {
	expect []core.Row // the rows as stored, in order
}

var errChanged = errors.New("a handler changed a row that was stored already")

// stored checks that vdb-core wants the row that PostgreSQL has.
func (b *batch) stored(row core.Row) error {
	if len(b.expect) == 0 || !same(row, b.expect[0]) {
		return errChanged
	}
	b.expect = b.expect[1:]
	return nil
}

// keys are one unique index's new keys in a batch.
type keys struct {
	oid   uint32
	index index
	types []string
	rows  []uint32 // the row each key belongs to, counted over the batch
	vals  [][]string
}

// inserts are a batch's new rows of one table.
type inserts struct {
	t       *table
	gone    bool // every Source row was deleted, so none can have a key
	rows    []core.Row
	images  [][]core.KeyImage
	indexes []*keys
}

// writeBatch works through a batch in order; rows inserted into one table with
// no other kind of change between them go to vdb-core in one call. The answer
// names the first row whose key the Source has, if there is one. Unsettled: the
// last rows may still fail, so vdb-core learns of the batch when they stand.
func (s *sess) writeBatch(w *wr, r *rd, settled bool) error {
	var writes []func() error
	var t *table
	wanted := false // the old rows, once more: by a trigger or a foreign key
	gone := false
	var groups []*inserts
	var in *inserts
	byOid := map[uint32]*keys{}
	refused, by := ^uint32(0), uint32(0)
	check := func() error {
		for _, g := range groups {
			s.table = g.t
			if g.gone {
				continue
			}
			for _, k := range g.indexes {
				n, held, err := s.firstHeld(g.t, k)
				if err != nil {
					return err
				}
				if held && n < refused { // of two in one row, the first index is named
					refused, by = n, k.oid
				}
			}
		}
		for _, g := range groups {
			if refused != ^uint32(0) {
				break
			}
			writes = append(writes, func() error {
				s.batch.expect = g.rows
				res, err := s.core.Insert(g.t.id, g.rows, g.images)
				if err != nil {
					return err
				}
				for _, x := range res {
					if x.Err != nil {
						return x.Err
					}
				}
				if len(s.batch.expect) != 0 {
					return errChanged
				}
				return nil
			})
		}
		groups, in = nil, nil
		clear(byOid)
		return nil
	}
	for no := uint32(0); len(r.b) > 0 && refused == ^uint32(0); {
		switch kind := r.u8(); kind {
		case 't':
			t, in = s.tableOf(r), nil
			wanted, gone = r.u8() == 1, r.u8() == 1
			for _, g := range groups {
				if g.t == t {
					in = g
				}
			}
		case 'x':
			k := &keys{oid: r.u32(), index: r.index()}
			for range k.index.cols {
				k.types = append(k.types, r.str())
			}
			if in == nil {
				in = &inserts{t: t, gone: gone}
				groups = append(groups, in)
			}
			in.indexes = append(in.indexes, k)
			byOid[k.oid] = k
		case 'I':
			if in == nil {
				in = &inserts{t: t, gone: gone}
				groups = append(groups, in)
			}
			row := r.row(len(t.cols))
			in.rows = append(in.rows, row)
			in.images = append(in.images, []core.KeyImage{t.image(row)})
			for n := r.u8(); n > 0; n-- {
				k := byOid[r.u32()]
				if k == nil {
					return errors.New("a key of an index that was not described")
				}
				v := make([]string, len(k.types))
				for i := range v {
					v[i] = r.str()
				}
				k.rows, k.vals = append(k.rows, no), append(k.vals, v)
			}
			no++
		case 'U', 'D':
			if err := check(); err != nil {
				return err
			}
			if refused != ^uint32(0) {
				break
			}
			s.table = t
			writes = append(writes, s.applyChange(kind, t, r, wanted))
			no++
		default:
			return errors.New("unknown write " + string(kind))
		}
	}
	if err := check(); err != nil {
		return err
	}
	if refused == ^uint32(0) {
		w.u8(0)
		s.unsettled = append(s.unsettled, writes...)
		if settled {
			return s.tell()
		}
		return nil
	}
	w.u8(1).u32(refused).u32(by)
	return nil
}

// tell tells vdb-core of the batches whose writes stand.
func (s *sess) tell() error {
	writes := s.unsettled
	s.unsettled = nil
	s.batch = &batch{}
	defer func() { s.batch = nil }()
	for _, write := range writes {
		if err := write(); err != nil {
			return err
		}
	}
	return nil
}

// applyChange returns what tells vdb-core of one update or delete vdb.so has made.
func (s *sess) applyChange(kind byte, t *table, r *rd, wanted bool) func() error {
	src := r.u8() == 1
	a := r.addr()
	ref := core.RowRef{Origin: core.OriginDelta, SourceKey: r.val().B}
	ref.PK.Raw = a.bytes()
	if src {
		ref.Origin = core.OriginSource
		ref.PK.Image = core.KeyImage(ref.SourceKey)
		if wanted {
			if g, ok := s.givenRow(t, a); ok {
				s.remember(t, a, g)
			}
		}
	} else {
		ref.PK.Image = t.image(r.row(len(t.cols)))
	}
	if kind == 'D' {
		return func() error { return s.core.Delete(t.id, ref) }
	}
	row := r.row(len(t.cols))
	return func() error {
		s.batch.expect = []core.Row{row}
		if err := s.core.Update(t.id, ref, row, []core.KeyImage{t.image(row)}); err != nil {
			return err
		}
		if len(s.batch.expect) != 0 {
			return errChanged
		}
		return nil
	}
}

// firstHeld returns the first row of a batch whose key a Source row that still
// counts has. One query answers for all keys, and almost always finds none.
func (s *sess) firstHeld(t *table, k *keys) (uint32, bool, error) {
	if len(k.vals) == 0 {
		return 0, false, nil
	}
	held, err := s.anyHeld(t, k, 0, len(k.vals))
	if err != nil || !held {
		return 0, false, err
	}
	// Values are compared by the Source, so it also says which row it was.
	lo, hi := 0, len(k.vals)
	for hi-lo > 1 {
		mid := (lo + hi) / 2
		held, err := s.anyHeld(t, k, lo, mid)
		if err != nil {
			return 0, false, err
		}
		if held {
			hi = mid
		} else {
			lo = mid
		}
	}
	return k.rows[lo], true, nil
}

func (s *sess) anyHeld(t *table, k *keys, from, to int) (bool, error) {
	held, err := s.sourceHolds(t, k.cond(from, to), true)
	return held != keyFree, err
}

var inArray = strings.NewReplacer(`\`, `\\`, `"`, `\"`)

// arrayElement writes a value as part of an array's text.
func arrayElement(v string) string { return `"` + inArray.Replace(v) + `"` }

// cond is the condition that finds any of the keys.
func (k *keys) cond(from, to int) string {
	var b strings.Builder
	if len(k.types) == 1 && !strings.HasSuffix(k.types[0], "]") {
		b.WriteString("{")
		for i, v := range k.vals[from:to] {
			if i > 0 {
				b.WriteByte(',')
			}
			b.WriteString(arrayElement(v[0]))
		}
		b.WriteString("}")
		return k.index.cols[0] + " = ANY (" + literal(b.String()) + "::" + k.types[0] + "[])"
	}
	b.WriteString("(" + strings.Join(k.index.cols, ", ") + ") IN (VALUES ")
	for i, v := range k.vals[from:to] {
		if i > 0 {
			b.WriteString(", ")
		}
		b.WriteByte('(')
		for j := range v {
			if j > 0 {
				b.WriteString(", ")
			}
			b.WriteString(literal(v[j]) + "::" + k.types[j])
		}
		b.WriteByte(')')
	}
	b.WriteByte(')')
	return b.String()
}
