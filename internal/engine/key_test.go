package engine

import (
	"fmt"
	"net/url"
	"strings"
	"testing"

	"quackmux/internal/config"
)

func TestKeyRoundTrip(t *testing.T) {
	keys := []Key{
		{ShareLevel: ShareUser, Owner: "alice", Subdomain: "default", Profile: "default"},
		{ShareLevel: ShareGroup, Owner: "team/a#b c", Subdomain: "etl", Profile: "large", PoolIndex: 3},
		{ShareLevel: ShareServer, Subdomain: "default", Profile: "default"},
		{ShareLevel: ShareConnection, Owner: "sess-123", Profile: "default"},
	}
	for _, k := range keys {
		got, err := ParseKey(k.String())
		if err != nil || got != k {
			t.Fatalf("%v: round trip %+v %v", k, got, err)
		}
		if len(k.Hash()) != 32 {
			t.Fatalf("hash length %d", len(k.Hash()))
		}
	}
	a := Key{ShareLevel: ShareGroup, Owner: "a/b", Subdomain: "c", Profile: "d"}
	b := Key{ShareLevel: ShareGroup, Owner: "a", Subdomain: "b/c", Profile: "d"}
	if a.String() == b.String() || a.Hash() == b.Hash() {
		t.Fatal("escaping must prevent key collisions")
	}
	for _, bad := range []string{"", "USER/a/b/c", "BOGUS/a/b/c#0", "USER/a/b#0", "USER/a/b/c#x", "USER/%zz/b/c#0"} {
		if _, err := ParseKey(bad); err == nil {
			t.Errorf("ParseKey(%q) accepted", bad)
		}
	}
}

func TestParseShareLevelAndSubdomain(t *testing.T) {
	for in, want := range map[string]ShareLevel{"connection": ShareConnection, " User ": ShareUser, "GROUP": ShareGroup, "server": ShareServer} {
		if got, err := ParseShareLevel(in); err != nil || got != want {
			t.Errorf("%q -> %s %v", in, got, err)
		}
	}
	if _, err := ParseShareLevel("SERVER_LOCAL"); err == nil {
		t.Error("unknown level accepted")
	}
	for s, ok := range map[string]bool{"default": true, "a": true, "etl-1": true, "-x": false, "x-": false, "A": false,
		"": false, strings.Repeat("a", 32): true, strings.Repeat("a", 33): false, "a_b": false} {
		if ValidSubdomain(s) != ok {
			t.Errorf("ValidSubdomain(%q) = %v", s, !ok)
		}
	}
}

func TestRenderInitSQL(t *testing.T) {
	sql := RenderInitSQL(config.Profile{
		Settings: map[string]string{"threads": "4", "memory_limit": "2GB", "search_path": "it's"},
		InitSQL:  "  ATTACH 'ducklake:x' AS lake  ",
	})
	want := "SET memory_limit = '2GB';\nSET search_path = 'it''s';\nSET threads = '4';\nATTACH 'ducklake:x' AS lake;\n"
	if sql != want {
		t.Fatalf("got\n%s\nwant\n%s", sql, want)
	}
	if RenderInitSQL(config.Profile{}) != "" {
		t.Fatal("empty profile must render nothing")
	}
}

func TestKeySize(t *testing.T) {
	// Keys without a size render exactly as in quackmux 0.2: hashes, labels
	// and volume names of running engines stay the same.
	plain := Key{ShareLevel: ShareUser, Owner: "alice", Subdomain: "default", Profile: "s"}
	if got := plain.String(); got != "USER/alice/default/s#0" {
		t.Fatalf("unsized key %q", got)
	}
	sized := plain
	sized.Size = "cpu=1500m,memory=8Gi"
	if got := sized.String(); got != "USER/alice/default/s;cpu=1500m,memory=8Gi#0" {
		t.Fatalf("sized key %q", got)
	}
	if sized.Hash() == plain.Hash() {
		t.Fatal("sizes must be engines of their own")
	}
	for _, k := range []Key{
		sized,
		{ShareLevel: ShareConnection, Owner: "sess-1", Profile: "a;b", Size: "memory=512Mi"},
		{ShareLevel: ShareUser, Owner: "bob", Subdomain: "etl", Profile: "a,b=c", Size: "cpu=2", PoolIndex: 2},
	} {
		got, err := ParseKey(k.String())
		if err != nil || got != k {
			t.Errorf("%q: round trip %+v %v", k.String(), got, err)
		}
		if got.Base().Size != k.Size {
			t.Errorf("Base drops the size of %q", k.String())
		}
		if sz, err := config.ParseSize(k.Size); err != nil || sz.String() != k.Size {
			t.Errorf("size %q of %q: %v", k.Size, k.String(), err)
		}
	}
	// A ';' in a profile name is escaped and does not start a size.
	if s := (Key{ShareLevel: ShareUser, Owner: "a", Subdomain: "d", Profile: "x;cpu=2"}).String(); strings.Count(s, ";") != 0 {
		t.Errorf("profile ';' not escaped: %q", s)
	}
	for _, bad := range []string{
		"USER/a/d/s;#0", "USER/a/d/s;cpu#0", "USER/a/d/s;cpu=#0", "USER/a/d/s;CPU=2#0", "USER/a/d/s;cpu=2,#0",
		"USER/a/d/s;cpu=2;memory=1Gi#0", "USER/a/d/s;cpu=-2#0", "USER/a/d/s;cpu=1.5#0",
	} {
		if k, err := ParseKey(bad); err == nil {
			t.Errorf("ParseKey(%q) accepted: %+v", bad, k)
		}
	}
}

// parseKey02 is ParseKey of quackmux 0.2 (before sizes), kept to check that an
// older gateway still parses the keys of sized engines: it must find their
// pods (and then drain them as outdated) instead of ignoring them.
func parseKey02(s string) (Key, error) {
	var k Key
	head, idx, ok := strings.Cut(s, "#")
	if !ok {
		return k, fmt.Errorf("invalid engine key %q", s)
	}
	parts := strings.Split(head, "/")
	if len(parts) != 4 {
		return k, fmt.Errorf("invalid engine key %q", s)
	}
	lvl, err := ParseShareLevel(parts[0])
	if err != nil {
		return k, err
	}
	k.ShareLevel = lvl
	for i, dst := range []*string{&k.Owner, &k.Subdomain, &k.Profile} {
		if *dst, err = url.PathUnescape(parts[i+1]); err != nil {
			return k, fmt.Errorf("invalid engine key %q: %w", s, err)
		}
	}
	if _, err := fmt.Sscanf(idx, "%d", &k.PoolIndex); err != nil {
		return k, fmt.Errorf("invalid pool index in engine key %q", s)
	}
	return k, nil
}

func TestSizedKeyOnOlderGateway(t *testing.T) {
	k := Key{ShareLevel: ShareUser, Owner: "alice", Subdomain: "default", Profile: "s", Size: "cpu=2,memory=8Gi"}
	got, err := parseKey02(k.String())
	if err != nil {
		t.Fatalf("0.2 parser rejects a sized key: %v", err)
	}
	if got.Profile != "s;cpu=2,memory=8Gi" || got.Owner != "alice" {
		t.Fatalf("0.2 parser: %+v", got)
	}
	// Unsized keys parse the same in both versions.
	plain := Key{ShareLevel: ShareGroup, Owner: "team/a", Subdomain: "etl", Profile: "m", PoolIndex: 1}
	old, err := parseKey02(plain.String())
	if err != nil || old != plain {
		t.Fatalf("0.2 parser: %+v %v", old, err)
	}
}
