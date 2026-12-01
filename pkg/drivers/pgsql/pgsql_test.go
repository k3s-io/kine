package pgsql

import (
	"errors"
	"net/url"
	"os"
	"strings"
	"sync"
	"testing"

	"github.com/jackc/pgerrcode"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/k3s-io/kine/pkg/drivers"
	"github.com/k3s-io/kine/pkg/drivers/generic"
)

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
