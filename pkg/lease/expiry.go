package lease

import (
	"context"
	"time"

	"github.com/k3s-io/kine/pkg/server"
	"github.com/sirupsen/logrus"
)

const (
	// tickInterval is how often the leases are read from the storage.
	tickInterval = time.Second
	// requestTimeout bounds one request of the lessor: a storage that does
	// not answer counts as down.
	requestTimeout = 10 * time.Second
	// scanTimeout bounds one page of the list of all keys.
	scanTimeout = time.Minute
	// retryInterval is when a key that could not be deleted is tried again.
	retryInterval = time.Minute
	// renewWindow is how long no lease is ended once the storage answers
	// again: the holders could not renew meanwhile. etcd extends its leases
	// the same way when the leader changes.
	renewWindow  = 5 * time.Second
	listPageSize = 1000
)

// lease is a record as the lessor has listed it.
type lease struct {
	// revision of the record; a renewal changes it.
	revision int64
	// deadline is the time to live after the lessor first saw the revision:
	// a renewal learned of late only makes the lease live longer.
	deadline time.Time
}

// tick reads the leases, ends the ones whose time is up, and deletes the
// keys of the leases that are gone.
func (l *Lessor) tick(ctx context.Context) {
	tick, idle := l.begin()
	if idle {
		return
	}
	asked := time.Now()
	records, err := l.list(ctx)
	if err != nil {
		l.listFailed(ctx, err)
		return
	}
	now := time.Now()
	for id, revision := range l.note(records, now, now.Sub(asked) > tickInterval) {
		// at the revision listed: a renewal made since keeps the lease
		_, record, ended, err := l.delete(ctx, recordKey(id), revision)
		if err != nil {
			logrus.Warnf("Lease %d is not ended, next try in %s: %v", id, renewWindow, err)
		}
		l.mu.Lock()
		if err != nil {
			l.leases[id] = lease{revision: revision, deadline: time.Now().Add(renewWindow)}
		} else if ended || record == nil {
			delete(l.leases, id)
		}
		l.mu.Unlock()
		// writes hang: list the leases again before the rest
		if time.Since(now) > renewWindow {
			break
		}
	}
	started := time.Now()
	for key, revision := range l.orphans(tick, started) {
		// the rest at the next tick: the other leases do not wait for these keys
		if time.Since(started) > tickInterval {
			break
		}
		err := l.deleteKey(ctx, key, revision)
		if err == nil {
			continue
		}
		logrus.Warnf("Key %s of an ended lease is not deleted, next try in %s: %v", key, retryInterval, err)
		l.mu.Lock()
		if k := l.keys[key]; k.revision == revision {
			k.retry = time.Now().Add(retryInterval)
			l.keys[key] = k
		}
		l.mu.Unlock()
	}
}

// listFailed takes note of a list the storage has not answered: the holders
// cannot renew their leases either.
func (l *Lessor) listFailed(ctx context.Context, err error) {
	if ctx.Err() != nil {
		return
	}
	l.mu.Lock()
	known := l.outage
	l.outage, l.dirty = true, true
	l.mu.Unlock()
	if !known {
		logrus.Warnf("No lease is ended until the storage answers again: %v", err)
	}
}

func (l *Lessor) delete(ctx context.Context, key string, revision int64) (int64, *server.KeyValue, bool, error) {
	ctx, cancel := context.WithTimeout(ctx, requestTimeout)
	defer cancel()
	return l.storage.Delete(ctx, key, revision)
}

// listPage lists the records of leases, or with keysOnly the keys of
// everything: the SQL backends answer that with all keys at once.
func (l *Lessor) listPage(ctx context.Context, keysOnly bool, from, end string, revision int64) (int64, []*server.KeyValue, error) {
	timeout := requestTimeout
	if keysOnly {
		timeout = scanTimeout
	}
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	return l.storage.List(ctx, from, end, listPageSize, revision, keysOnly)
}

// list returns the records of all leases, page by page.
func (l *Lessor) list(ctx context.Context) ([]*server.KeyValue, error) {
	revision, page, err := l.listPage(ctx, false, recordPrefix, recordEnd, 0)
	records := page
	// a page may lack the few records that were deleted while it was read
	for err == nil && len(page) > listPageSize/2 {
		_, page, err = l.listPage(ctx, false, page[len(page)-1].Key+"\x00", recordEnd, revision)
		records = append(records, page...)
	}
	return records, err
}

// note replaces the leases by the listed ones and returns those whose time
// is up, with the revision of each.
//
// After a list that was not answered, or answered late, no lease is ended
// for renewWindow. Lists that stay slow open that window once, not at every
// tick. A lease whose renewal has failed gets the window for itself.
func (l *Lessor) note(records []*server.KeyValue, now time.Time, slow bool) map[int64]int64 {
	l.mu.Lock()
	defer l.mu.Unlock()
	heldUntil := now.Add(renewWindow)
	window := l.outage || slow && now.Sub(l.lastSlow) > 2*renewWindow
	if slow {
		l.lastSlow = now
	}
	if window {
		logrus.Infof("The storage was down or slow, leases are ended from %s on", heldUntil.Format(time.TimeOnly))
	}
	missed := l.missed
	l.outage, l.missed = false, map[int64]struct{}{}
	listed := make(map[int64]lease, len(records))
	due := map[int64]int64{}
	for _, record := range records {
		id, ok := recordID(record.Key)
		if !ok {
			continue
		}
		known, seen := l.leases[id]
		if !seen || known.revision != record.ModRevision {
			known = lease{revision: record.ModRevision}
			// a record without a time to live is never ended
			if ttl, err := recordTTL(record); err == nil {
				known.deadline = now.Add(time.Duration(ttl) * time.Second)
			}
		}
		if _, unrenewed := missed[id]; (window || unrenewed) && !known.deadline.IsZero() && known.deadline.Before(heldUntil) {
			known.deadline = heldUntil
		}
		listed[id] = known
		if !known.deadline.IsZero() && !known.deadline.After(now) {
			due[id] = known.revision
		}
	}
	l.leases = listed
	return due
}
