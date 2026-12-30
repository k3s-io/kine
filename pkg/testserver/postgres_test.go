package testserver

import (
	"os"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5"
	"go.etcd.io/etcd/client/v3/kubernetes"
	"go.etcd.io/etcd/server/v3/embed"
)

func TestPostgresCreateAtFilledRevision(t *testing.T) {
	endpoint := os.Getenv("KINE_ENDPOINT")
	if !strings.HasPrefix(endpoint, "postgres://") {
		t.Skip("KINE_ENDPOINT env var is not a postgres DSN")
	}
	var dir string
	client := RunEtcd(t, func(cfg *embed.Config) { dir = cfg.Dir })
	defer client.Close()

	// RunEtcd gives every test a database of its own, named after its directory.
	dsn, err := setDatabasePath(endpoint, dir)
	if err != nil {
		t.Fatal(err)
	}
	ctx := t.Context()
	db, err := pgx.Connect(ctx, dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close(ctx)

	// In this private database, put a gap fill at the next sequence value
	// to reproduce a poller winning the race against an in-flight insert.
	var gap int64
	err = db.QueryRow(ctx, `
		INSERT INTO kine (id, name, created, deleted, create_revision, prev_revision, lease)
		SELECT id, 'gap-' || id, 0, 1, 0, 0, 0 FROM (SELECT last_value + 1 AS id FROM kine_id_seq) AS gap
		RETURNING id`).Scan(&gap)
	if err != nil {
		t.Fatal(err)
	}

	const key = "/gap-test"
	put, err := client.OptimisticPut(ctx, key, []byte("created"), 0, kubernetes.PutOptions{})
	if err != nil || !put.Succeeded {
		t.Fatalf("create failed: %+v, %v", put, err)
	}
	get, err := client.Get(ctx, key, kubernetes.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if get.KV == nil || get.KV.ModRevision != put.Revision || put.Revision <= gap || string(get.KV.Value) != "created" {
		t.Fatalf("create acknowledged at revision %d after gap %d, read back %v", put.Revision, gap, get.KV)
	}
}
