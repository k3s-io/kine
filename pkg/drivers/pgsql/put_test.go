package pgsql_test

import (
	"cmp"
	"os"
	"slices"
	"strconv"
	"strings"
	"testing"

	"github.com/k3s-io/kine/pkg/testserver"
	clientv3 "go.etcd.io/etcd/client/v3"
	"golang.org/x/sync/errgroup"
)

func TestConcurrentPutPrevKV(t *testing.T) {
	scheme, _, _ := strings.Cut(os.Getenv("KINE_ENDPOINT"), "://")
	if scheme != "postgres" && scheme != "postgresql" {
		t.Skip("set KINE_ENDPOINT to run against PostgreSQL")
	}
	client := testserver.RunEtcd(t, nil)
	defer client.Close()

	const key = "/put"
	first, err := client.Put(t.Context(), key, "initial")
	if err != nil {
		t.Fatal(err)
	}
	type write struct {
		value string
		reply *clientv3.PutResponse
	}
	writes := make([]write, 16)
	group, ctx := errgroup.WithContext(t.Context())
	start := make(chan struct{})
	for i := range writes {
		group.Go(func() error {
			<-start
			value := strconv.Itoa(i)
			reply, err := client.Put(ctx, key, value, clientv3.WithPrevKV())
			writes[i] = write{value, reply}
			return err
		})
	}
	close(start)
	if err := group.Wait(); err != nil {
		t.Fatal(err)
	}
	slices.SortFunc(writes, func(a, b write) int { return cmp.Compare(a.reply.Header.Revision, b.reply.Header.Revision) })
	rev, value := first.Header.Revision, "initial"
	for _, w := range writes {
		prev := w.reply.PrevKv
		if prev == nil || prev.ModRevision != rev || string(prev.Value) != value || w.reply.Header.Revision <= rev {
			t.Fatalf("put %q: expected previous revision %d and value %q, got %v", w.value, rev, value, w.reply)
		}
		rev, value = w.reply.Header.Revision, w.value
	}
}
