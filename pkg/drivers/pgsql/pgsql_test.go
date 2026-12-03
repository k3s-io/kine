package pgsql

import (
	"context"
	"database/sql"
	"errors"
	"net/url"
	"os"
	"slices"
	"strings"
	"sync"
	"testing"

	"github.com/jackc/pgerrcode"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/stdlib"
	"github.com/k3s-io/kine/pkg/drivers"
	"github.com/k3s-io/kine/pkg/drivers/generic"
	"github.com/k3s-io/kine/pkg/logstructured/sqllog"
	"github.com/k3s-io/kine/pkg/query"
)

var postgresTestOptions = query.Options{
	ParamCharacter: "$",
	Numbered:       true,
	IntegerType:    "INTEGER",
	ConflictPost:   insertConflictClause,
}

// A temporary table shadows any existing Kine log on this connection.
func postgresReadFixture(t *testing.T) (*sql.Tx, *generic.Generic) {
	t.Helper()
	dsn := os.Getenv("KINE_ENDPOINT")
	if !strings.HasPrefix(dsn, "postgres://") {
		t.Skip("KINE_ENDPOINT env var is not a postgres DSN")
	}
	config, err := pgx.ParseConfig(dsn)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	var wg sync.WaitGroup
	t.Cleanup(func() {
		cancel()
		wg.Wait()
	})
	dialect, err := generic.OpenDB(ctx, &wg, "pgx", stdlib.GetConnector(*config), generic.ConnectionPoolConfig{}, postgresTestOptions, nil)
	if err != nil {
		t.Fatal(err)
	}
	tx, err := dialect.DB.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { tx.Rollback() })
	if _, err := tx.Exec(strings.Replace(schema[0], "CREATE TABLE IF NOT EXISTS", "CREATE TEMP TABLE", 1)); err != nil {
		t.Fatal(err)
	}
	for _, index := range schema[1:] {
		if _, err := tx.Exec(index); err != nil {
			t.Fatal(err)
		}
	}
	return tx, dialect
}

func TestPostgresRevisionReads(t *testing.T) {
	tx, dialect := postgresReadFixture(t)
	_, err := tx.Exec(`INSERT INTO kine(id,name,created,deleted,create_revision,prev_revision,lease,value,old_value) VALUES
		(1,'compact_rev_key',1,0,0,2,0,NULL,NULL), (2,'a',1,0,0,0,0,'one',NULL),
		(3,'a',0,1,2,2,0,NULL,'one'), (4,'b',1,0,0,0,0,'two',NULL), (5,'a',1,0,0,3,0,'three',NULL)`)
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		stmt      *query.Named
		args      []any
		withValue bool
		revision  int64
		value     string
		deleted   bool
	}{
		{dialect.GetSingleValSQL, []any{"a", false}, true, 5, "three", false},
		{dialect.GetSingleValSQL, []any{"absent", false}, true, 0, "", false},
		{dialect.ListRevisionStartValSQL, []any{"a", 2, false}, true, 2, "one", false},
		{dialect.ListRevisionStartValSQL, []any{"a", 3, false}, true, 0, "", false},
		{dialect.ListRevisionStartSQL, []any{"a", 4, true}, false, 3, "", true},
	} {
		rows, err := tx.Query(tc.stmt.Query, tc.args...)
		if err != nil {
			t.Fatal(err)
		}
		batch, compact, err := sqllog.RowsToEvents(rows, tc.withValue, false)
		if err != nil {
			t.Fatal(err)
		}
		if batch.CurrentRev != 5 || compact != 2 {
			t.Fatalf("point read %v: got head/compact %d/%d", tc.args, batch.CurrentRev, compact)
		}
		if tc.revision == 0 {
			if len(batch.Events) != 0 {
				t.Fatalf("point read %v: expected an empty result, got %v", tc.args, batch.Events)
			}
			continue
		}
		if len(batch.Events) != 1 {
			t.Fatalf("point read %v: got %d events", tc.args, len(batch.Events))
		}
		event := batch.Events[0]
		if event.KV.ModRevision != tc.revision || string(event.KV.Value) != tc.value || event.Delete != tc.deleted {
			t.Fatalf("point read %v: got revision %d value %q deleted %t", tc.args, event.KV.ModRevision, event.KV.Value, event.Delete)
		}
	}
	count := query.New(countSQL("WHERE name >= ? AND name < ? AND id <= ?", true), postgresTestOptions, "CountRevision")
	for _, tc := range []struct {
		revision, want int64
	}{{1, 0}, {2, 1}, {3, 0}, {4, 1}, {5, 2}} {
		var head, compact, got int64
		if err := tx.QueryRow(count.Query, "a", "c", tc.revision, false).Scan(&head, &compact, &got); err != nil {
			t.Fatal(err)
		}
		if head != 5 || compact != 2 || got != tc.want {
			t.Fatalf("count at %d: revisions %d/%d, got %d, want %d", tc.revision, head, compact, got, tc.want)
		}
	}
	for _, tc := range []struct {
		predicate string
		args      []any
		limit     int64
		want      []int64
	}{
		{"id > ?", []any{2}, 2, []int64{3, 4}},
		{"id > ?", []any{5}, 1, nil},
		{"name = ? AND id > ?", []any{"a", 2}, 0, []int64{3, 5}},
		{"name >= ? AND name < ? AND id > ?", []any{"a", "c", 3}, 1, []int64{4}},
	} {
		q := query.New(generic.AfterSQL(tc.predicate), postgresTestOptions, "After").WithLimit(tc.limit)
		rows, err := tx.Query(q.Query, tc.args...)
		if err != nil {
			t.Fatal(err)
		}
		batch, compact, err := sqllog.RowsToEvents(rows, true, true)
		if err != nil {
			t.Fatal(err)
		}
		var ids []int64
		for _, event := range batch.Events {
			ids = append(ids, event.KV.ModRevision)
		}
		if !slices.Equal(ids, tc.want) || batch.CurrentRev != 5 || compact != 2 {
			t.Fatalf("%s %v: revisions %d/%d, events %v, want %v", tc.predicate, tc.args, batch.CurrentRev, compact, ids, tc.want)
		}
	}
}

func TestPostgresAppendAfterNullCreateRevision(t *testing.T) {
	tx, _ := postgresReadFixture(t)
	var first, next int64
	if err := tx.QueryRow(`INSERT INTO kine(name, created, deleted, create_revision, prev_revision, value)
		VALUES ('key', 1, 0, NULL, 0, 'old') RETURNING id`).Scan(&first); err != nil {
		t.Fatal(err)
	}
	q := query.New(insertReturningSQL, postgresTestOptions, "InsertReturning")
	if err := tx.QueryRow(q.Query, 0, first, "key", 0, 0, first, 0, []byte("new"), "key", first).Scan(&next); err != nil {
		t.Fatal(err)
	}
	var create, prev int64
	var oldValue []byte
	if err := tx.QueryRow("SELECT create_revision, prev_revision, old_value FROM kine WHERE id = $1", next).
		Scan(&create, &prev, &oldValue); err != nil {
		t.Fatal(err)
	}
	if create != first || prev != first || string(oldValue) != "old" {
		t.Fatalf("append after revision %d: create=%d prev=%d old_value=%q", first, create, prev, oldValue)
	}
}

func TestFillAtWrittenRevision(t *testing.T) {
	endpoint := os.Getenv("KINE_ENDPOINT")
	if !strings.HasPrefix(endpoint, "postgres://") {
		t.Skip("KINE_ENDPOINT env var is not a postgres DSN")
	}
	u, err := url.Parse(endpoint)
	if err != nil {
		t.Fatal(err)
	}
	// Keep the schema and all writes private to one database session.
	params := u.Query()
	params.Set("search_path", "pg_temp")
	u.RawQuery = params.Encode()
	var wg sync.WaitGroup
	t.Cleanup(wg.Wait)
	d, err := openDialect(t.Context(), &wg, &drivers.Config{
		DataSourceName:       strings.TrimPrefix(u.String(), u.Scheme+"://"),
		ConnectionPoolConfig: generic.ConnectionPoolConfig{MaxOpen: 1, MaxIdle: 1},
	})
	if err != nil {
		t.Fatal(err)
	}

	ctx := t.Context()
	const key = "/writer-first"
	rev, err := d.Insert(ctx, key, true, false, 0, 0, []byte("original"))
	if err != nil || rev == 0 {
		t.Fatalf("insert returned revision %d, error %v", rev, err)
	}
	if err := d.Fill(ctx, rev); err != nil {
		t.Fatalf("fill at occupied revision %d: %v", rev, err)
	}
	var name, value string
	if err := d.DB.QueryRowContext(ctx, "SELECT name, value FROM kine WHERE id = $1", rev).Scan(&name, &value); err != nil {
		t.Fatal(err)
	}
	if name != key || value != "original" {
		t.Fatalf("row at revision %d has key %q and value %q", rev, name, value)
	}

	// A different unique violation does not establish that the revision exists.
	if _, err := d.DB.ExecContext(ctx, "CREATE UNIQUE INDEX test_lease ON kine (lease)"); err != nil {
		t.Fatal(err)
	}
	err = d.Fill(ctx, rev+1)
	var pgErr *pgconn.PgError
	if !errors.As(err, &pgErr) || pgErr.Code != pgerrcode.UniqueViolation || pgErr.ConstraintName != "test_lease" {
		t.Fatalf("fill at free revision returned %v, want unique violation on test_lease", err)
	}
}
