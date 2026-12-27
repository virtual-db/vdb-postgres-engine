package engine

import (
	"errors"
	"sync"

	core "github.com/virtual-db/vdb-core"
)

// storage is vdb-core's storage interface (core.Storage) over the client's own
// PostgreSQL session. PostgreSQL keeps the rows, their versions, snapshots and
// savepoints, and commits them with the client's commit, so most calls about
// transactions have nothing to do here.
type storage struct{}

var _ core.Storage = storage{}

// sessions finds a session by the connection id vdb-core knows it by.
var sessions sync.Map

func sessionOf(info core.SessionInfo) *sess {
	s, _ := sessions.Load(info.ConnID)
	return s.(*sess)
}

func (storage) Begin(info core.SessionInfo) core.StorageTx { return storageTx{sessionOf(info)} }

func (storage) Restore([]*core.Write, uint64) error {
	return errors.New("VDB for Postgres does not restore changes yet")
}
func (storage) Committed() core.DeltaReader { return noDelta{} }
func (storage) Stats() core.DeltaStats      { return core.DeltaStats{} }

// Bytes is what vdb.so last said of each table; it says so when there is a limit.
func (storage) Bytes() uint64 { return sizes.sum() }

type noDelta struct{}

func (noDelta) Tables() []core.TableID                            { return nil }
func (noDelta) Rows(core.TableID, func(core.DeltaRowInfo) bool)   {}
func (noDelta) Touched(core.TableID, func(core.TouchedInfo) bool) {}

type storageTx struct{ s *sess }

func (storageTx) Snapshot() error { return nil }
func (storageTx) DropSnapshot()   {}
func (storageTx) Undo(int) error  { return nil }

// Publish is where vdb-core makes a commit visible. PostgreSQL does that here,
// so it returns when PostgreSQL has: the event comes after it.
func (x storageTx) Publish(uint64) error { return x.s.publish() }

func (storageTx) End() {}

func (x storageTx) View(core.TableID, core.ReadView, bool) (core.StoredTable, error) {
	return stored{x.s}, nil
}

func (x storageTx) Probe(core.TableID, core.ReadView) (core.WriteProbe, error) {
	return probe{x.s}, nil
}

var errUnused = errors.New("vdb.so locks and rereads rows itself")

func (storageTx) Newest(core.TableID, core.KeyImage) (*core.StoredRow, error) {
	return nil, errUnused
}
func (storageTx) NewestFor(core.TableID, core.SourceKey) (bool, *core.StoredRow, error) {
	return false, nil, errUnused
}

// Write returns when PostgreSQL has stored the change, for the same reason.
func (x storageTx) Write(w *core.Write) error {
	if err := x.store(w); err != nil {
		return err
	}
	if w.Kind != core.WritePut && w.Kind != core.WriteRemove {
		return nil // the Source's rows are hidden already
	}
	return x.s.stands()
}

func (x storageTx) store(w *core.Write) error {
	st := x.s.steps()
	switch {
	case w.Kind == core.WritePut && w.Old == nil:
		return st.insert(w.Row.Row)
	case w.Kind == core.WritePut:
		return st.replace(w.Old, w.Row.Row)
	case w.Kind == core.WriteRemove:
		return st.remove(w.Old)
	case w.Kind == core.WriteTruncate:
		return st.truncate()
	}
	return nil // PostgreSQL has its own catalog
}

// stored is one table as a read sees it. PostgreSQL returns its own rows and
// puts them in order with the Source's, so vdb-core only asks which Source rows
// are hidden. The one exception is sess.merged.
type stored struct{ s *sess }

func (v stored) Detached() bool          { return v.s.merging != nil }
func (v stored) Size() (int, int, error) { return 0, len(v.s.hiddenKeys), nil }

func (v stored) Hidden(keys []core.SourceKey, _ []core.KeyImage) ([]core.Verdict, error) {
	out := make([]core.Verdict, len(keys))
	if v.s.unhide || v.s.untouched || len(keys) == 0 {
		return out, nil
	}
	hidden, err := v.s.steps().hidden(keys)
	for i := range hidden {
		out[i].Touched = hidden[i]
	}
	return out, err
}

func (v stored) ByIdentity(core.ImageRange, core.Direction) (core.RowIter, error) {
	return &oneRow{v.s.merging}, nil
}
func (v stored) ByIndex(core.IndexID, core.ImageRange, core.Direction) (core.RowIter, error) {
	return &oneRow{v.s.merging}, nil
}
func (stored) Find(keys []core.Key) ([]core.Found, error) { return nil, errUnused }
func (v stored) HiddenKeys() ([]core.TouchedInfo, error) {
	out := make([]core.TouchedInfo, len(v.s.hiddenKeys))
	for i, k := range v.s.hiddenKeys {
		out[i] = core.TouchedInfo{Key: k, Count: 1}
	}
	return out, nil
}
func (stored) ShadowImages() ([]core.KeyImage, error) { return nil, nil }

type oneRow struct{ row *core.StoredRow }

func (o *oneRow) Next() (*core.StoredRow, error) {
	r := o.row
	o.row = nil
	return r, nil
}
func (*oneRow) Close() {}

// probe answers the write rules. PostgreSQL checks each unique index as it adds
// the row to it and asks for the Source's side then (sess.sourceHolds), so
// vdb-core is told that the table has no Source to look at.
type probe struct{ s *sess }

func (probe) Detached() bool { return true }
func (probe) Taken(_ core.KeyImage, keys []core.UniqueKey) ([]bool, error) {
	return make([]bool, len(keys)), nil
}
func (probe) Gone(keys []core.SourceKey) ([]bool, error) { return make([]bool, len(keys)), nil }

// Row returns the stored row being changed. The rules use only its image.
func (p probe) Row(img core.KeyImage) (*core.StoredRow, error) {
	return &core.StoredRow{Image: img, Origin: core.OriginDelta}, nil
}
