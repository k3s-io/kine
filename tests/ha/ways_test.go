//go:build ha

package ha

import (
	"database/sql"
	"testing"
	"time"
)

// The tests of this file are about the stand itself: what a broken way to
// the database does to what is sent over it.

// A row inserted over a held way is not in the database while the way is
// held, and is there when the way is restored: the insert has waited on
// the way and was delivered, with its answer, after the return.
func TestHeldWayDeliversLate(t *testing.T) {
	const heldFor = 2 * time.Second
	s := newStand(t, standOptions{})
	direct, err := sql.Open("pgx", s.database)
	if err != nil {
		t.Fatal(err)
	}
	defer direct.Close()
	over, err := sql.Open("pgx", s.through[0])
	if err != nil {
		t.Fatal(err)
	}
	defer over.Close()
	if _, err := over.ExecContext(t.Context(), "CREATE TABLE late (n int)"); err != nil {
		t.Fatal(err)
	}

	s.inputs[0].hold(t)
	sent := time.Now()
	inserted := make(chan error, 1)
	go func() {
		_, err := over.ExecContext(t.Context(), "INSERT INTO late VALUES (1)")
		inserted <- err
	}()
	select {
	case err := <-inserted:
		t.Fatalf("the insert over a held way has ended in %s, error %v; want it to wait", time.Since(sent), err)
	case <-time.After(heldFor):
	}
	if rows := count(t, direct); rows != 0 {
		t.Fatalf("%d rows in the database while the way is held, want none", rows)
	}

	s.inputs[0].restore(t)
	select {
	case err := <-inserted:
		if err != nil {
			t.Fatalf("the insert sent before the way was held and delivered after: %v", err)
		}
	case <-time.After(patience):
		t.Fatalf("the insert has not ended in %s after the way was restored", patience)
	}
	if rows := count(t, direct); rows != 1 {
		t.Errorf("%d rows in the database after the way was restored, want 1", rows)
	}
}

func count(t *testing.T, db *sql.DB) int {
	t.Helper()
	var rows int
	if err := db.QueryRowContext(t.Context(), "SELECT count(*) FROM late").Scan(&rows); err != nil {
		t.Fatal(err)
	}
	return rows
}
