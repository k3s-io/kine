package testserver

import (
	"errors"
	"net/url"
	"os"
	"strings"
	"testing"

	"github.com/jackc/pgerrcode"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"go.etcd.io/etcd/client/v3/kubernetes"
)

func TestPostgresCreateAtFilledRevision(t *testing.T) {
	endpoint := os.Getenv("KINE_ENDPOINT")
	if !strings.HasPrefix(endpoint, "postgres://") {
		t.Skip("KINE_ENDPOINT env var is not a postgres DSN")
	}
	cfg := NewTestConfig(t)
	cfg.ListenClientUrls[0] = url.URL{Scheme: "http", Host: "127.0.0.1:0"}
	client := RunEtcd(t, cfg)
	defer client.Close()

	endpoint, err := setDatabasePath(endpoint, cfg.Dir)
	if err != nil {
		t.Fatal(err)
	}
	ctx := t.Context()
	db, err := pgx.Connect(ctx, endpoint)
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

func TestPostgresRestoreMissingIndex(t *testing.T) {
	endpoint := os.Getenv("KINE_ENDPOINT")
	if !strings.HasPrefix(endpoint, "postgres://") {
		t.Skip("KINE_ENDPOINT env var is not a postgres DSN")
	}
	cfg := NewTestConfig(t)
	cfg.ListenClientUrls[0] = url.URL{Scheme: "http", Host: "127.0.0.1:0"}
	start := func(t *testing.T) {
		RunEtcd(t, cfg).Close()
	}
	// Reuse the private database across starts, stopping Kine between each one.
	if !t.Run("fresh", start) {
		return
	}
	endpoint, err := setDatabasePath(endpoint, cfg.Dir)
	if err != nil {
		t.Fatal(err)
	}
	ctx := t.Context()
	db, err := pgx.Connect(ctx, endpoint)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close(ctx)

	const insert = `INSERT INTO kine (name, created, deleted, create_revision, prev_revision, lease) VALUES ('existing', 1, 0, 0, 0, 0)`
	if _, err := db.Exec(ctx, insert); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(ctx, "DROP INDEX kine_name_prev_revision_uindex CASCADE"); err != nil {
		t.Fatal(err)
	}
	if !t.Run("missing index", start) || !t.Run("already repaired", start) {
		return
	}
	var count int
	if err := db.QueryRow(ctx, "SELECT count(*) FROM kine WHERE name = 'existing' AND prev_revision = 0").Scan(&count); err != nil {
		t.Fatal(err)
	}
	if count != 1 {
		t.Fatalf("found %d existing rows, want 1", count)
	}
	_, err = db.Exec(ctx, insert)
	var pgErr *pgconn.PgError
	if !errors.As(err, &pgErr) || pgErr.Code != pgerrcode.UniqueViolation || pgErr.ConstraintName != "kine_name_prev_revision_uindex" {
		t.Fatalf("inserting a duplicate after restart returned %v, want a violation of the restored unique index", err)
	}
}
