// Package storetest gives a test a database of its own.
package storetest

import (
	"context"
	"net/url"
	"os"
	"strings"
	"testing"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	"github.com/tranlynhathao/millrace/internal/store"
)

// Open makes an empty database on the server TEST_DATABASE_URL names, and
// drops it when the test ends. Without the variable the test is skipped.
func Open(t *testing.T) *store.Store {
	t.Helper()
	s, _ := OpenAt(t)
	return s
}

// OpenAt is Open for a test that also has to reach the database itself: the
// second value is its address.
func OpenAt(t *testing.T) (*store.Store, string) {
	t.Helper()
	admin := os.Getenv("TEST_DATABASE_URL")
	if admin == "" {
		t.Skip("TEST_DATABASE_URL is not set")
	}
	ctx := context.Background()
	conn, err := pgx.Connect(ctx, admin)
	if err != nil {
		t.Fatal(err)
	}
	name := "test_" + strings.ReplaceAll(uuid.NewString(), "-", "")
	if _, err := conn.Exec(ctx, "CREATE DATABASE "+name); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if _, err := conn.Exec(ctx, "DROP DATABASE "+name+" WITH (FORCE)"); err != nil {
			t.Error(err)
		}
		_ = conn.Close(ctx)
	})
	at, err := url.Parse(admin)
	if err != nil {
		t.Fatal(err)
	}
	at.Path = "/" + name
	s, err := store.Open(ctx, at.String())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(s.Close) // before the database is dropped: cleanups run last first
	return s, at.String()
}
