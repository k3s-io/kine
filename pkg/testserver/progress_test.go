package testserver

import (
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/sirupsen/logrus"
	clientv3 "go.etcd.io/etcd/client/v3"
	"go.etcd.io/etcd/server/v3/embed"
)

// Once writes stop, a watch progress notification should report the same
// revision as a read.
func TestProgressRevision(t *testing.T) {
	if testing.Short() {
		t.Skip("Skipping progress revision test in short mode.")
	}
	var progressNotifyInterval time.Duration
	client := RunEtcd(t, func(cfg *embed.Config) {
		progressNotifyInterval = cfg.WatchProgressNotifyInterval
	})
	t.Log("Reducing log verbosity to INFO")
	logrus.SetLevel(logrus.InfoLevel)
	ctx := clientv3.WithRequireLeader(t.Context())
	watch := client.Watch(ctx, "/watched/", clientv3.WithPrefix(), clientv3.WithProgressNotify())

	put := func(key string) {
		if _, err := client.Put(ctx, key, "x"); err != nil {
			t.Error(err)
		}
	}
	// revisions returns the header revision of a read, and that of the
	// progress notification answering a request made after the read.
	revisions := func() (read, notified int64) {
		for len(watch) > 0 {
			<-watch
		}
		resp, err := client.KV.Get(ctx, "/other/0")
		if err != nil {
			t.Fatal(err)
		}
		if err := client.RequestProgress(ctx); err != nil {
			t.Fatal(err)
		}
		for {
			select {
			case w := <-watch:
				if w.IsProgressNotify() {
					return resp.Header.Revision, w.Header.Revision
				}
			case <-time.After(progressNotifyInterval):
				t.Fatal("no progress notification")
			}
		}
	}

	for i := range 20 {
		put(fmt.Sprintf("/other/%d", i%4))
	}
	for i := range 5000 {
		if i%100 == 0 {
			t.Logf("Test progress: %d/%d", i, 5000)
		}
		var wg sync.WaitGroup
		for j := range 4 {
			wg.Go(func() { put(fmt.Sprintf("/other/%d", j)) })
		}
		wg.Wait()
		time.Sleep(10 * time.Millisecond)
		if read, notified := revisions(); notified < read {
			// Give the poll loop a second to catch up; nothing writes meanwhile.
			time.Sleep(time.Second)
			if read2, notified2 := revisions(); notified2 < read2 {
				t.Fatalf("iteration %d: read revision %d, progress revision %d; still %d and %d after 1s without writes",
					i, read, notified, read2, notified2)
			}
		}
	}
}
