package engine

import (
	"fmt"
	"log"
	"maps"
	"slices"
	"sync"

	"github.com/jackc/pgx/v5"
	core "github.com/virtual-db/vdb-core"
)

// vdb-core has the catalog of record; this file keeps it in step with VDB's
// PostgreSQL. A table comes to it in one of two ways:
//
//   - The schema copy, a session of VDB's own, loads it: vdb.schema.loaded.
//   - A client creates, changes or drops it. The change belongs to the client's
//     transaction: vdb-core takes it over, and raises vdb.schema.invalidated,
//     when PostgreSQL has committed.
//
// Until then only the client's own session knows the table as changed.

// tableKey is a table's place in PostgreSQL, whatever its name.
type tableKey struct {
	db  string
	oid uint32
}

// ddl is what a transaction has done to tables so far.
type ddl struct {
	tables  map[tableKey]*table // nil: dropped
	objects []core.Object       // views, routines and triggers
	done    chan struct{}       // closed when the transaction has ended
}

var (
	tabMu   sync.Mutex
	tables  = map[tableKey]*table{} // committed
	byID    = map[core.TableID]*table{}
	pending = map[*ddl]bool{} // of all sessions
	nextID  core.TableID
)

// parseTable reads a request's table.
func (s *sess) parseTable(r *rd) *table {
	start := r.b
	t := &table{db: s.db}
	t.oid = r.u32()
	t.mirrored = r.u8() == 1
	ns, name := r.str(), r.str()
	t.name = pgx.Identifier{ns, name}.Sanitize()
	def := core.TableDef{Namespace: []string{s.db, ns}, Name: name, Kind: core.Local}
	id := core.IndexDef{ID: 0, Name: "identity", Unique: true, Primary: true, EqualityProven: true}
	n := int(r.u32())
	for i := 0; i < n; i++ {
		v := r.val()
		f := r.u8()
		t.cols = append(t.cols, string(v.B))
		t.pk = append(t.pk, f&1 != 0)
		t.uk = append(t.uk, f&2 != 0)
		def.Columns = append(def.Columns, core.ColumnDef{Name: string(v.B), Pos: uint16(i), Nullable: true})
		if f&1 != 0 {
			id.Columns = append(id.Columns, uint16(i))
		}
	}
	if t.mirrored {
		t.name = pgx.Identifier{r.str(), r.str()}.Sanitize()
		for _, c := range t.cols {
			v := string(r.val().B)
			t.there = append(t.there, v)
			t.renamed = t.renamed || c != "" && v != "" && c != v
		}
		for range t.cols {
			t.added = append(t.added, r.val())
		}
		def.Kind = core.Mirrored
		def.Source = &core.SourceMapping{}
	}
	t.desc = string(start[:len(start)-len(r.b)])
	def.Indexes = []core.IndexDef{id}
	t.def = def
	return t
}

func (t *table) place() tableKey { return tableKey{t.db, t.oid} }

func (t *table) number(id core.TableID) { t.id, t.def.ID = id, id }

// tableOf returns the table a request is about.
func (s *sess) tableOf(r *rd) *table {
	t := s.parseTable(r)
	key := t.place()
	if s.ddl != nil {
		if own := s.ddl.tables[key]; own != nil && own.desc == t.desc {
			return own
		}
	}
	tabMu.Lock()
	defer tabMu.Unlock()
	for {
		old := tables[key]
		if old != nil && old.desc == t.desc {
			return old
		}
		// Another session has made it so. PostgreSQL has committed that, or it
		// could not be seen here, but vdb-core has yet to hear of it.
		var by *ddl
		for d := range pending {
			if x := d.tables[key]; d != s.ddl && x != nil && x.desc == t.desc {
				by = d
			}
		}
		if by == nil {
			break
		}
		tabMu.Unlock()
		<-by.done
		tabMu.Lock()
	}
	if err := t.load(tables[key]); err != nil {
		panic(refusal{err})
	}
	return t
}

// load puts a table into vdb-core's catalog outside any transaction. old is
// what is known of it. The caller holds tabMu.
func (t *table) load(old *table) error {
	if old != nil {
		t.number(old.id)
	} else {
		nextID++
		t.number(nextID)
	}
	if t.mirrored {
		if err := t.describe(); err != nil {
			return err
		}
	}
	if d, ok := api.Catalog().TableByName(t.def.Namespace, t.def.Name); ok && d.ID != t.id {
		// The table that had this name was dropped, or renamed and not used since.
		// It keeps its number, and gets its new name when it is used again.
		if was := byID[d.ID]; was != nil && d.Name == t.def.Name {
			was.desc = ""
		}
		d.Name = fmt.Sprintf("%s (was table %d)", d.Name, d.ID)
		if err := api.Catalog().Load([]core.TableDef{d}, nil); err != nil {
			return err
		}
	}
	if old != nil && t.mirrored && !old.mirrored {
		// The schema copy has just tied it to the Source; Load would keep it local.
		if _, err := api.Catalog().ApplySource(core.SourceChange{Kind: core.SourceTableDropped, ID: t.id}); err != nil {
			return err
		}
	}
	if err := api.Catalog().Load([]core.TableDef{t.def}, nil); err != nil {
		return err
	}
	tables[t.place()] = t
	byID[t.id] = t
	return nil
}

// known is a table as this session sees it.
func (s *sess) known(key tableKey) *table {
	if s.ddl != nil {
		if t, ok := s.ddl.tables[key]; ok {
			return t
		}
	}
	return tables[key]
}

// staged is this transaction's changes, for one more. The caller holds tabMu.
func (s *sess) staged() *ddl {
	if s.ddl == nil {
		s.ddl = &ddl{tables: map[tableKey]*table{}, done: make(chan struct{})}
		pending[s.ddl] = true
	}
	return s.ddl
}

// defined takes over a table that the client has created or changed.
func (s *sess) defined(r *rd) error {
	t := s.parseTable(r)
	key := t.place()
	tabMu.Lock()
	defer tabMu.Unlock()
	old := s.known(key)
	change := core.CatalogChange{Kind: core.CreateTable}
	if old == nil {
		nextID++
		t.number(nextID)
	} else {
		t.number(old.id)
		change = core.CatalogChange{Kind: core.AlterTable, ID: t.id, Local: t.changed(old)}
	}
	if t.mirrored {
		if err := t.describe(); err != nil {
			return err
		}
	}
	change.Table = t.def
	if _, err := s.core.ApplyDDL(change); err != nil {
		return err
	}
	s.staged().tables[key] = t
	return nil
}

// changed says what a client did to a table of the Source's, for the record.
func (t *table) changed(old *table) *core.LocalChange {
	for i, c := range t.cols {
		switch {
		case i >= len(old.cols):
			return &core.LocalChange{Kind: core.AddColumn, Object: c}
		case c == "" && old.cols[i] != "":
			return &core.LocalChange{Kind: core.DropColumn, Object: old.cols[i]}
		}
	}
	return &core.LocalChange{Kind: core.OtherChange, Object: t.def.Name}
}

// dropped takes over that the client has dropped a table.
func (s *sess) dropped(key tableKey) error {
	tabMu.Lock()
	defer tabMu.Unlock()
	t := s.known(key)
	if t == nil {
		return nil // made and dropped before anybody heard of it
	}
	if _, err := s.core.ApplyDDL(core.CatalogChange{Kind: core.DropTable, ID: t.id}); err != nil {
		return err
	}
	s.staged().tables[key] = nil
	return nil
}

// droppedDatabase does the same for all tables of a database.
func (s *sess) droppedDatabase(db string) error {
	tabMu.Lock()
	var keys []tableKey
	for k := range tables {
		if k.db == db {
			keys = append(keys, k)
		}
	}
	tabMu.Unlock()
	for _, k := range keys {
		if err := s.dropped(k); err != nil {
			return err
		}
	}
	return nil
}

// object notes a view, routine or trigger. vdb-core records one in a change set
// of its own, so it gets it when PostgreSQL has committed.
func (s *sess) object(r *rd) {
	o := core.Object{Kind: r.str(), Dropped: r.u8() == 1}
	o.Namespace, o.Name = []string{s.db, r.str()}, r.str()
	o.Engine = []byte(r.str())
	tabMu.Lock()
	defer tabMu.Unlock()
	d := s.staged()
	d.objects = append(d.objects, o)
}

// ddlMark is what a savepoint keeps of the changes before it.
func (s *sess) ddlMark() ddl {
	if s.ddl == nil {
		return ddl{}
	}
	return ddl{tables: maps.Clone(s.ddl.tables), objects: slices.Clone(s.ddl.objects)}
}

// ddlBack returns to it.
func (s *sess) ddlBack(was ddl) {
	if s.ddl == nil {
		return
	}
	tabMu.Lock()
	defer tabMu.Unlock()
	s.ddl.tables, s.ddl.objects = maps.Clone(was.tables), was.objects
	if s.ddl.tables == nil {
		s.ddl.tables = map[tableKey]*table{}
	}
}

// ddlEnd ends the transaction's part. vdb-core's catalog has the changes, if
// they were committed.
func (s *sess) ddlEnd(committed bool) {
	d := s.ddl
	if d == nil {
		return
	}
	s.ddl = nil
	if committed {
		for _, o := range d.objects {
			if err := api.Catalog().RecordObject(o); err != nil {
				log.Printf("%s %s ran but could not be recorded: %v", o.Kind, o.Name, err)
			}
		}
	}
	tabMu.Lock()
	defer tabMu.Unlock()
	if committed {
		for key, t := range d.tables {
			if t != nil {
				tables[key], byID[t.id] = t, t
			} else if old := tables[key]; old != nil {
				delete(tables, key)
				delete(byID, old.id)
				sizes.set(key, 0)
			}
		}
	}
	delete(pending, d)
	close(d.done)
}

func (s *sess) tableByID(id core.TableID) *table {
	if s.table != nil && s.table.id == id {
		return s.table
	}
	tabMu.Lock()
	defer tabMu.Unlock()
	return byID[id]
}
