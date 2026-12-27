package engine

import (
	"errors"
	"log"
)

// vdb-core raises an event when its pipeline has come past the point where the
// storage carried the change out. Here PostgreSQL carries it out, after it has
// the answer to its request. So the storage sends that answer and waits inside
// the pipeline until vdb.so reports what became of the change:
//
//	a write    V: the row is stored with its index entries
//	           a, A: a savepoint or the transaction was rolled back; K: the insert was withdrawn
//	a commit   Z: PostgreSQL has committed, and others see it
//	           A: it has not
//
// If the change was undone the pipeline ends there, and no event is raised.
// Nothing here goes by time.

// openWrite is a write that vdb.so waits for the answer of.
type openWrite struct {
	answer       func() (*wr, error)
	withdrawable bool
}

var (
	errRows    = errors.New("a handler may change a row that is written, but not the number of rows")
	errOutcome = errors.New("PostgreSQL is committing")
)

// request is the next one; none when vdb.so has gone.
func (s *sess) request() ([]byte, bool) {
	if b := s.undone; b != nil {
		s.undone = nil
		return b, true
	}
	b, ok := <-s.reqs
	return b, ok
}

// serve works on a request and answers it. A write or a commit answers its own
// request, and what is left to answer then is the report of its outcome. If
// that was an undo, it is served next, and answered there.
func (s *sess) serve(b []byte) {
	out, err := s.handle(b[0], &rd{b[1:]})
	if b[0] == 'y' || b[0] == 'z' || s.undone != nil {
		return // y and z have no answer: vdb.so would not read it before it asks something
	}
	s.reply(out, err)
}

// stands waits until the row that vdb-core has just written is stored.
func (s *sess) stands() error {
	if s.batch != nil {
		return nil // it is already
	}
	o := s.open
	if o == nil {
		return errRows
	}
	s.open = nil
	out, err := o.answer()
	if err != nil {
		return err
	}
	s.reply(out, nil)
	for {
		b, ok := s.request()
		if !ok {
			return errAborted
		}
		switch b[0] {
		case 'V':
			return nil
		case 'a', 'A':
			s.undone = b
			return errAborted
		case 'K':
			if o.withdrawable {
				s.undone = b
				return errAborted
			}
		}
		s.serve(b) // for an index entry of this row
	}
}

// written ends a write that vdb-core has returned from.
func (s *sess) written(err error) error {
	if err == nil && s.open != nil {
		err = errRows
	}
	s.open = nil
	return err
}

// publish lets PostgreSQL commit and waits until it has.
func (s *sess) publish() error {
	s.approved = true
	s.reply(&wr{}, nil)
	for {
		b, ok := s.request()
		if !ok {
			log.Printf("connection %d ended while PostgreSQL was committing; no event is raised", s.id)
			return errAborted
		}
		switch b[0] {
		case 'Z':
			s.forget()
			return nil
		case 'A':
			s.undone = b
			return errAborted
		case 'y', 'z':
			s.serve(b)
		default:
			s.reply(nil, errOutcome)
		}
	}
}

// commit runs vdb-core's commit. A plugin can refuse it until PostgreSQL has
// been told to go ahead.
func (s *sess) commit() error {
	s.approved = false
	err := s.core.Commit()
	if s.approved {
		if s.undone == nil {
			s.ddlEnd(true)
		}
		if err != nil && s.undone == nil {
			log.Printf("after the commit: %v", err)
		}
		return nil
	}
	return err
}
