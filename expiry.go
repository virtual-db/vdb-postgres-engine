package engine

import (
	"context"
	"errors"
	"fmt"
	"log"
	"sync"
	"time"
)

// A Source snapshot is an open transaction there, and keeps the Source from
// cleaning up. So one that nobody reads from is closed, and no statement starts
// on a very old one. The settings and the rules are those of VDB for MySQL.
type expiry struct {
	mu      sync.Mutex // held by whoever uses the connection to the Source
	open    bool
	expired bool
	opened  time.Time
	used    time.Time
	stmt    uint64 // the last statement whose first request was checked
	count   int    // snapshots that expired; their cursors are gone
	timer   *time.Timer
}

// before checks the snapshot for a request and keeps it from expiring until after.
func (s *sess) before() error {
	x := &s.expiry
	x.mu.Lock()
	first := x.stmt != s.stmt
	x.stmt = s.stmt
	tooOld := x.open && first && time.Since(x.opened) > config.SnapshotMaxAge
	if !x.expired && !tooOld {
		return nil
	}
	if tooOld {
		s.expire()
	}
	if config.SnapshotRelaxed {
		x.expired, s.begin = false, true
		return nil
	}
	x.mu.Unlock()
	why := "after VDB_SOURCE_SNAPSHOT_IDLE_TIMEOUT idle"
	if tooOld {
		why = fmt.Sprintf("at the age of VDB_SOURCE_SNAPSHOT_MAX_AGE (%s)", config.SnapshotMaxAge)
	}
	return errors.New("the Source snapshot expired " + why + "; retry the transaction")
}

// after ends what before began. open: the request has left a snapshot open.
func (s *sess) after(open bool) {
	x := &s.expiry
	defer x.mu.Unlock()
	x.used = time.Now()
	if open && !x.open {
		x.opened = x.used
		if x.timer == nil {
			x.timer = time.AfterFunc(config.SnapshotIdle, s.idles)
		} else {
			x.timer.Reset(config.SnapshotIdle)
		}
	}
	x.open = open
}

// idles runs when the snapshot may have been idle for long enough.
func (s *sess) idles() {
	x := &s.expiry
	x.mu.Lock()
	defer x.mu.Unlock()
	if !x.open {
		return
	}
	if left := config.SnapshotIdle - time.Since(x.used); left > 0 {
		x.timer.Reset(left)
		return
	}
	s.expire()
}

// expire closes the snapshot. The caller holds expiry.mu.
func (s *sess) expire() {
	x := &s.expiry
	x.open, x.expired = false, true
	x.count++
	s.unclosed = ""
	if _, err := s.src.Exec(context.Background(), "ROLLBACK"); err != nil {
		log.Print(err)
	}
	api.Emit("vdb.snapshot.expired", map[string]any{"ConnectionID": s.id, "AgeMs": time.Since(x.opened).Milliseconds()})
}

// closeCursor closes a cursor with the next query, if its snapshot is still open.
// The end of the snapshot closes it too.
func (s *sess) closeCursor(name string, expired int) {
	x := &s.expiry
	x.mu.Lock()
	defer x.mu.Unlock()
	if x.open && x.count == expired {
		s.unclosed += "CLOSE " + name + "; "
	}
}

// ended forgets the snapshot, which the caller closes. It returns false if
// there is nothing left to close.
func (s *sess) ended() bool {
	x := &s.expiry
	x.mu.Lock()
	defer x.mu.Unlock()
	was := x.open
	x.open, x.expired = false, false
	return was
}

func (s *sess) expirations() int {
	s.expiry.mu.Lock()
	defer s.expiry.mu.Unlock()
	return s.expiry.count
}
