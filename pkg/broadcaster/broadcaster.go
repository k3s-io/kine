package broadcaster

import (
	"context"
	"sync"

	"github.com/k3s-io/kine/pkg/server"
	"github.com/sirupsen/logrus"
)

type ConnectFunc func() (chan server.EventBatch, error)

type Broadcaster struct {
	sync.Mutex
	running bool
	subs    map[chan server.EventBatch]struct{}
}

func (b *Broadcaster) Watch(ctx context.Context, connect ConnectFunc) <-chan server.EventBatch {
	eventCh, err := b.subscribe(ctx, connect)
	if err != nil {
		logrus.Errorf("Failed to subscribe to broadcaster: %v", err)
		// Return a closed channel rather than nil so that callers ranging over
		// it end the watch instead of blocking forever.
		closed := make(chan server.EventBatch)
		close(closed)
		return closed
	}
	return eventCh
}

// Start connects the broadcaster to its source before anyone subscribes.
func (b *Broadcaster) Start(connect ConnectFunc) error {
	b.Lock()
	defer b.Unlock()

	if b.running {
		return nil
	}
	return b.start(connect)
}

func (b *Broadcaster) subscribe(ctx context.Context, connect ConnectFunc) (<-chan server.EventBatch, error) {
	b.Lock()
	defer b.Unlock()

	if !b.running {
		if err := b.start(connect); err != nil {
			return nil, err
		}
	}

	sub := make(chan server.EventBatch, 100)
	if b.subs == nil {
		b.subs = map[chan server.EventBatch]struct{}{}
	}
	b.subs[sub] = struct{}{}
	go func() {
		<-ctx.Done()
		b.unsub(sub, true)
	}()

	return sub, nil
}

func (b *Broadcaster) unsub(sub chan server.EventBatch, lock bool) {
	if lock {
		b.Lock()
	}
	if _, ok := b.subs[sub]; ok {
		close(sub)
		delete(b.subs, sub)
	}
	if lock {
		b.Unlock()
	}
}

func (b *Broadcaster) start(connect ConnectFunc) error {
	c, err := connect()
	if err != nil {
		return err
	}

	go b.stream(c)
	b.running = true
	return nil
}

func (b *Broadcaster) stream(input chan server.EventBatch) {
	for item := range input {
		b.Lock()
		for sub := range b.subs {
			select {
			case sub <- item:
			default:
				// Slow consumer, drop
				go b.unsub(sub, true)
			}
		}
		b.Unlock()
	}

	b.Lock()
	for sub := range b.subs {
		b.unsub(sub, false)
	}
	b.running = false
	b.Unlock()
}
