package engine

import (
	"maps"

	core "github.com/virtual-db/vdb-core"
)

// The rules for the first change of a Source row, for locks on Source rows and
// for the Source's side of a unique check. They ask PostgreSQL for each fact
// and take its locks; vdb-core has no locks of its own.

// strength of a row lock, weakest first. vdb.so uses the same numbers.
type strength uint8

const (
	keyShare strength = iota
	share
	change    // a change that keeps the identity
	changeKey // a delete, or a change of the identity
)

// conflict reports whether two row locks exclude each other.
func (a strength) conflict(b strength) bool { return int(a)+int(b) >= 3 }

// waitPolicy says what a lock request does when it would wait.
type waitPolicy uint8

const (
	wait waitPolicy = iota
	skipLocked
	noWait
)

// touchState says who made the newest change of a Source row.
type touchState uint8

const (
	untouched touchState = iota
	touchedBySelf
	touchedByRunning
	touchedCommitted
)

// touch is the newest change of a Source row. address is PostgreSQL's own.
type touch struct {
	state    touchState
	strength strength
	owner    uint32
	address  []byte
}

type claimResult uint8

const (
	claimed claimResult = iota
	claimChanged
	claimWouldBlock
)

// claimAnswer is the outcome of asking for a row before changing or locking it.
type claimAnswer struct {
	result claimResult
	touch  touch // the change that got there first
}

// identityLocks counts the Source rows a transaction holds locked.
type identityLocks struct {
	n     int
	whole map[core.TableID]strength
	limit int // next count at which to try to lock the whole table
}

// copyOf keeps a savepoint's own count: rolling back to it releases the locks
// taken since, a whole-table one included.
func (id identityLocks) copyOf() identityLocks {
	id.whole = maps.Clone(id.whole)
	return id
}

// mirrors reports whether a table still reads from the Source.
func mirrors(t *table) bool {
	d, ok := api.Catalog().Table(t.id)
	return ok && d.Kind == core.Mirrored
}

// keepsKey is the strength of a change that keeps the unique keys of a Source
// row. A row without a unique key cannot be found again by its identity once it
// is stored, so nobody may keep a lock on the identity past this change: it
// counts as a change of the key.
func keepsKey(k core.SourceKey) strength {
	if len(k) > 0 && k[0] == 'w' {
		return changeKey
	}
	return change
}

// facts are what vdb.so found out about a row before it asked to change it.
type facts struct {
	locked   bool     // for a stored row, whether PostgreSQL could lock it
	strength strength // of the lock on a Source row's identity
	touch    touch    // the newest change of the Source row, seen under that lock
}

// claimToChange is claim for a change, with the facts that came with the
// request. Without them, or when they do not settle it, it asks step by step.
func (s *sess) claimToChange(t *table, ref core.RowRef, st strength, f *facts) (claimAnswer, error) {
	if ref.Origin == core.OriginDelta {
		if !f.locked {
			return claimAnswer{result: claimChanged}, nil
		}
		// The identity of the Source row it stands for comes second (see claim).
		// The lock may wait, but nothing is decided by it, so it can be a later step.
		if len(ref.SourceKey) > 0 && mirrors(t) {
			s.steps().later(lockStep(ref.SourceKey, st, wait))
		}
		return claimAnswer{}, nil
	}
	if f != nil {
		if f.strength == st && f.touch.leaves(st) {
			return claimAnswer{}, nil
		}
		if err := s.steps().unlockIdentity(ref.SourceKey, f.strength); err != nil {
			return claimAnswer{}, err
		}
	}
	return s.claim(t, ref, st, wait, false)
}

// leaves reports whether the newest change leaves the row free to be changed or
// locked with strength st. The weakest lock leaves changes that keep the
// identity alone, even committed ones: a foreign-key check needs only the key
// to stay.
func (c touch) leaves(st strength) bool {
	return c.state == untouched || c.state != touchedBySelf && !c.strength.conflict(st)
}

// claim gets a row ready to be changed or locked with strength s. When it
// returns claimed for a Source row, no other transaction has changed the row
// and none can until this one ends (keep) or calls unclaim.
func (s *sess) claim(t *table, ref core.RowRef, st strength, w waitPolicy, keep bool) (claimAnswer, error) {
	mirrored := len(ref.SourceKey) > 0 && mirrors(t)
	if ref.Origin == core.OriginDelta {
		// A stored row: PostgreSQL's own row lock decides. The identity of the
		// Source row it stands for comes second, for locks other sessions took
		// on that before the change was visible. The other way round, a session
		// that holds the row and wants it again would deadlock with a waiter.
		ok, err := s.steps().lockStored(ref, st, w)
		if err != nil || !ok {
			return claimAnswer{result: claimChanged}, err
		}
		if !mirrored {
			return claimAnswer{}, nil
		}
		ok, err = s.steps().lockIdentity(ref.SourceKey, st, w)
		if err != nil || !ok {
			return claimAnswer{result: claimWouldBlock}, err
		}
		return claimAnswer{}, nil
	}
	for {
		whole, all := s.idents.whole[t.id]
		all = all && keep && whole >= st
		if !all {
			ok, err := s.steps().lockIdentity(ref.SourceKey, st, w)
			if err != nil || !ok {
				return claimAnswer{result: claimWouldBlock}, err
			}
		}
		release := func() error {
			if all {
				return nil
			}
			return s.steps().unlockIdentity(ref.SourceKey, st)
		}
		c, err := s.steps().findTouched(ref.SourceKey)
		if err != nil {
			return claimAnswer{}, err
		}
		switch {
		case c.leaves(st):
			if keep && !all {
				err = s.countIdentity(t.id, st)
			}
			return claimAnswer{}, err
		case c.state == touchedByRunning:
			if err := release(); err != nil {
				return claimAnswer{}, err
			}
			if w != wait {
				return claimAnswer{result: claimWouldBlock}, nil
			}
			if err := s.steps().waitFor(c); err != nil {
				return claimAnswer{}, err
			}
		default: // changed by a committed transaction, or by this one
			return claimAnswer{result: claimChanged, touch: c}, release()
		}
	}
}

// unclaim releases what claim took for a change, once the change is stored.
func (s *sess) unclaim(t *table, ref core.RowRef, st strength) {
	if len(ref.SourceKey) > 0 && mirrors(t) {
		s.steps().later(unlockStep(ref.SourceKey, st))
	}
}

// keyHeld is the Source's half of a unique check. vdb.so uses the same numbers.
type keyHeld uint8

const (
	keyFree keyHeld = iota
	keyTaken
	keyUnsure // a running transaction decides
)

// countIdentity keeps PostgreSQL's lock table from filling up: past a limit
// the transaction tries, without waiting, to lock every row of the table with
// one lock, and tries again each time it has taken as many more.
func (s *sess) countIdentity(t core.TableID, st strength) error {
	id := &s.idents
	id.n++
	if id.limit == 0 {
		id.limit = config.IdentityLimit
	}
	if id.n < id.limit {
		return nil
	}
	ok, err := s.steps().lockEveryIdentity(st)
	if err != nil {
		return err
	}
	if !ok {
		id.limit += config.IdentityLimit
		return nil
	}
	if id.whole == nil {
		id.whole = map[core.TableID]strength{}
	}
	id.whole[t] = max(st, id.whole[t])
	return nil
}

// touchesOf asks for the newest change of each Source row in one message.
func (s *sess) touchesOf(t *table, keys []core.SourceKey) ([]touch, error) {
	if len(keys) == 0 {
		return nil, nil
	}
	return s.steps().findAllTouched(t, keys)
}

// sourceHolds reports whether a Source row that still counts matches a unique
// check's condition: one that nobody touched. A row a running transaction
// touched may come back, so it waits for that transaction, or says that it is
// unsure when it must not wait.
func (s *sess) sourceHolds(t *table, cond string, mayWait bool) (keyHeld, error) {
	if !mirrors(t) {
		return keyFree, nil
	}
	if err := s.core.Snapshot(); err != nil {
		return keyFree, err
	}
	for {
		found, err := (&snapshot{s}).read(t, cond, "")
		if err != nil {
			return keyFree, err
		}
		again := false
		touches, err := s.touchesOf(t, found.Keys)
		if err != nil {
			return keyFree, err
		}
		for _, c := range touches {
			if c.state == untouched {
				return keyTaken, nil
			}
		}
		for _, c := range touches {
			if c.state != touchedByRunning {
				continue
			}
			if !mayWait {
				return keyUnsure, nil
			}
			if err := s.steps().waitFor(c); err != nil {
				return keyFree, err
			}
			again = true
		}
		if !again {
			return keyFree, nil
		}
	}
}
