package upstream

import (
	"context"
	"errors"
	"slices"
	"strings"
	"testing"

	"quackmux/internal/quacktest"
	"quackmux/internal/wire"
)

// Databases lists the engine's databases on a control connection that is
// gone afterwards; DetachDatabases detaches by quoted name.
func TestDatabasesAndDetach(t *testing.T) {
	srv := quacktest.NewServer("engine-token")
	defer srv.Close()
	c, ctx := testClient(), context.Background()
	srv.AttachDatabase("lake")
	srv.AttachDatabase(`odd"name`)

	names, err := c.Databases(ctx, srv.URL(), "engine-token")
	if err != nil {
		t.Fatal(err)
	}
	want := append(slices.Clone(quacktest.DefaultDatabases), "lake", `odd"name`)
	if !slices.Equal(names, want) {
		t.Fatalf("listed %v, want %v", names, want)
	}
	if err := c.DetachDatabases(ctx, srv.URL(), "engine-token", []string{"lake", `odd"name`}); err != nil {
		t.Fatal(err)
	}
	if got := srv.Databases(); !slices.Equal(got, quacktest.DefaultDatabases) {
		t.Fatalf("after DETACH the engine lists %v, want %v", got, quacktest.DefaultDatabases)
	}
	if got := srv.Connections(); len(got) != 0 {
		t.Fatalf("control connections stayed: %v", got)
	}
	var sql []string
	for _, r := range srv.Received() {
		if r.Type == wire.TypePrepareRequest {
			sql = append(sql, r.SQL)
		}
	}
	wantSQL := []string{wire.DatabasesSQL, `DETACH DATABASE IF EXISTS "lake"`, `DETACH DATABASE IF EXISTS "odd""name"`}
	if !slices.Equal(sql, wantSQL) {
		t.Fatalf("queries %q, want %q", sql, wantSQL)
	}
}

func TestDatabasesErrors(t *testing.T) {
	srv := quacktest.NewServer("engine-token")
	defer srv.Close()
	c, ctx := testClient(), context.Background()

	srv.SetDatabasesError("Authorization callback failed: not allowed")
	_, err := c.Databases(ctx, srv.URL(), "engine-token")
	var ee *EngineError
	if !errors.As(err, &ee) || !strings.Contains(err.Error(), "not allowed") {
		t.Fatalf("listing refused: %v", err)
	}
	srv.SetDatabasesError("")

	srv.AttachDatabase("a")
	srv.AttachDatabase("b")
	srv.SetDetachError(`quackmux_authorize: not allowed on this engine: "detach"`)
	err = c.DetachDatabases(ctx, srv.URL(), "engine-token", []string{"a", "b"})
	if err == nil || !strings.Contains(err.Error(), `detach "a"`) {
		t.Fatalf("DETACH refused: %v", err)
	}
	if got := srv.Databases(); !slices.Contains(got, "a") || !slices.Contains(got, "b") {
		t.Fatalf("databases after a refused DETACH: %v", got)
	}
	if _, err := c.Databases(ctx, srv.URL(), "wrong-token"); err == nil {
		t.Fatal("a wrong token listed the databases")
	}
	if got := srv.Connections(); len(got) != 0 {
		t.Fatalf("control connections stayed: %v", got)
	}
}
