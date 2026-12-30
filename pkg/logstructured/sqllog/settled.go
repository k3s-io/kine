package sqllog

import (
	"context"
	"errors"
	"sync"
)

var errPollNotRunning = errors.New("the poll loop of the log is not running")

// settledRevision is the revision the poll loop has reached: every revision
// up to it has been seen as a row, as a fill or as compacted. It is ready once
// the poll loop has read the log that was there when it started.
type settledRevision struct {
	mu      sync.Mutex
	rev     int64
	ready   bool
	running bool
	changed chan struct{}
}

func (s *settledRevision) advance(rev int64, ready bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.rev, s.ready, s.running = max(rev, s.rev), ready, true
	s.wake()
}

func (s *settledRevision) stop() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.ready, s.running = false, false
	s.wake()
}

func (s *settledRevision) wake() {
	if s.changed != nil {
		close(s.changed)
		s.changed = nil
	}
}

func (s *settledRevision) isRunning() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.running
}

// below returns rev, or the settled revision if that is lower.
func (s *settledRevision) below(rev int64) int64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.running {
		return min(rev, s.rev)
	}
	return rev
}

// wait returns the revision once it is ready and has reached rev.
func (s *settledRevision) wait(ctx context.Context, rev int64) (int64, error) {
	for {
		settled, changed := s.reached(rev)
		if changed == nil {
			return settled, nil
		}
		select {
		case <-changed:
		case <-ctx.Done():
			return 0, ctx.Err()
		}
	}
}

// reached returns the revision, or the channel closed when it changes.
func (s *settledRevision) reached(rev int64) (int64, <-chan struct{}) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.ready && s.rev >= rev {
		return s.rev, nil
	}
	if s.changed == nil {
		s.changed = make(chan struct{})
	}
	return 0, s.changed
}

// WaitSettled returns when the poll loop has seen every revision up to rev.
func (s *SQLLog) WaitSettled(ctx context.Context, rev int64) error {
	_, err := s.settled.wait(ctx, rev)
	return err
}

func (s *SQLLog) SettledRevision(ctx context.Context) (int64, error) {
	if !s.settled.isRunning() {
		return 0, errPollNotRunning
	}
	return s.settled.wait(ctx, 0)
}

// StoredRevision reads the highest revision from the database.
func (s *SQLLog) StoredRevision(ctx context.Context) (int64, error) {
	return s.CurrentRevision(ctx, false)
}
