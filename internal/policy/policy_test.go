package policy

import (
	"errors"
	"net/http"
	"net/url"
	"strings"
	"testing"

	"quackmux/internal/auth"
	"quackmux/internal/config"
	"quackmux/internal/engine"
)

func testConfig(t *testing.T, extra string) *config.Config {
	t.Helper()
	c, err := config.Parse([]byte("auth: {mode: none}\n" + extra))
	if err != nil {
		t.Fatal(err)
	}
	return c
}

var alice = auth.Identity{User: "alice", Groups: []string{"analytics", "ops"}}

func TestOptionsPrecedence(t *testing.T) {
	h := http.Header{}
	h.Set("X-Quackmux-Share-Level", "server")
	h.Set("X-Quackmux-Subdomain", "fromheader")
	opts, err := Options(url.Values{"share_level": {"connection"}}, h)
	if err != nil {
		t.Fatal(err)
	}
	if opts[OptShareLevel] != "connection" || opts[OptSubdomain] != "fromheader" {
		t.Fatalf("precedence wrong: %v", opts)
	}
	if _, err := Options(url.Values{"colour": {"blue"}}, nil); err == nil {
		t.Fatal("unknown option accepted")
	}
}

func TestResolveDefaultsAndLevels(t *testing.T) {
	c := testConfig(t, "")
	d, err := Resolve(c, alice, map[string]string{}, "sess1")
	if err != nil {
		t.Fatal(err)
	}
	if d.Key != (engine.Key{ShareLevel: engine.ShareUser, Owner: "alice", Subdomain: "default", Profile: "default"}) {
		t.Fatalf("default key %+v", d.Key)
	}
	d, _ = Resolve(c, alice, map[string]string{OptShareLevel: "connection", OptSubdomain: "x"}, "sess1")
	if d.Key.Owner != "sess1" || d.Key.Subdomain != "" || d.Key.ShareLevel != engine.ShareConnection {
		t.Fatalf("connection key %+v", d.Key)
	}
	d, _ = Resolve(c, alice, map[string]string{OptShareLevel: "group"}, "s")
	if d.Key.Owner != "analytics" {
		t.Fatalf("primary group not used: %+v", d.Key)
	}
	d, _ = Resolve(c, alice, map[string]string{OptShareLevel: "group", OptGroup: "ops"}, "s")
	if d.Key.Owner != "ops" {
		t.Fatalf("explicit group not used: %+v", d.Key)
	}
	d, _ = Resolve(c, alice, map[string]string{OptShareLevel: "SERVER", OptSubdomain: "BI"}, "s")
	if d.Key.Owner != "" || d.Key.Subdomain != "bi" {
		t.Fatalf("server key %+v", d.Key)
	}
	for _, opts := range []map[string]string{
		{OptShareLevel: "group", OptGroup: "admins"},
		{OptShareLevel: "cluster"},
		{OptProfile: "missing"},
		{OptSubdomain: "-bad-"},
		{OptSubdomain: strings.Repeat("a", 40)},
	} {
		if _, err := Resolve(c, alice, opts, "s"); !errors.Is(err, ErrDenied) {
			t.Errorf("%v: want ErrDenied, got %v", opts, err)
		}
	}
	if _, err := Resolve(c, auth.Identity{User: "bob"}, map[string]string{OptShareLevel: "group"}, "s"); !errors.Is(err, ErrDenied) {
		t.Error("GROUP without groups must be denied")
	}
}

func TestProfileAccessRules(t *testing.T) {
	c := testConfig(t, `
profiles:
  default: {}
  gpu:
    allowedShareLevels: [USER, CONNECTION]
    allowedGroups: [ml]
`)
	ml := auth.Identity{User: "carol", Groups: []string{"ml"}}
	if _, err := Resolve(c, ml, map[string]string{OptProfile: "gpu"}, "s"); err != nil {
		t.Fatalf("ml member denied: %v", err)
	}
	if _, err := Resolve(c, ml, map[string]string{OptProfile: "gpu", OptShareLevel: "server"}, "s"); !errors.Is(err, ErrDenied) {
		t.Fatal("share level restriction not enforced")
	}
	if _, err := Resolve(c, alice, map[string]string{OptProfile: "gpu"}, "s"); !errors.Is(err, ErrDenied) {
		t.Fatal("group restriction not enforced")
	}
}

func TestOverrides(t *testing.T) {
	c := testConfig(t, `
limits: {maxSessionsPerUser: 5}
profiles:
  default: {}
  etl: {}
overrides:
  - groups: [ops]
    defaults: {shareLevel: SERVER, profile: etl, subdomain: ops}
    allowedShareLevels: [SERVER, USER]
    maxSessions: 50
  - users: ["*"]
    allowedProfiles: [default]
`)
	d, err := Resolve(c, alice, map[string]string{}, "s")
	if err != nil {
		t.Fatal(err)
	}
	if d.Key.ShareLevel != engine.ShareServer || d.Key.Profile != "etl" || d.Key.Subdomain != "ops" || d.MaxSessions != 50 {
		t.Fatalf("override defaults not applied: %+v", d)
	}
	if _, err := Resolve(c, alice, map[string]string{OptShareLevel: "connection"}, "s"); !errors.Is(err, ErrDenied) {
		t.Fatal("override share level restriction not enforced")
	}
	bob := auth.Identity{User: "bob"}
	d, err = Resolve(c, bob, map[string]string{}, "s")
	if err != nil || d.MaxSessions != 5 || d.Key.Profile != "default" {
		t.Fatalf("second override: %+v %v", d, err)
	}
	if _, err := Resolve(c, bob, map[string]string{OptProfile: "etl"}, "s"); !errors.Is(err, ErrDenied) {
		t.Fatal("allowedProfiles not enforced")
	}
}

func TestSizeOptions(t *testing.T) {
	h := http.Header{}
	h.Set("X-Quackmux-Memory", "4Gi")
	h.Set("X-Quackmux-Cpu", "2")
	opts, err := Options(url.Values{"memory": {"8GiB"}}, h)
	if err != nil {
		t.Fatal(err)
	}
	if opts[OptMemory] != "8GiB" || opts[OptCPU] != "2" {
		t.Fatalf("options %v", opts)
	}
	for _, tc := range []struct {
		token url.Values
		want  string
	}{
		{url.Values{"memory": {"8 Gi"}}, `invalid option memory "8 Gi"`},
		{url.Values{"cpu": {"lots"}}, `invalid option cpu "lots"`},
		{url.Values{"mem": {"8Gi"}}, `unknown option "mem" in token (known: cpu, group, memory, profile, share_level, subdomain, user)`},
	} {
		if _, err := Options(tc.token, nil); err == nil || !strings.Contains(err.Error(), tc.want) {
			t.Errorf("%v: error %v, want %q", tc.token, err, tc.want)
		}
	}

	c := testConfig(t, `
defaults: {profile: s}
overrides:
  - users: [carol]
    defaults: {memory: 8Gi, cpu: "2"}
profiles:
  s:
    resources:
      requests: {cpu: "1", memory: 4Gi}
      limits: {memory: 4Gi}
    sizing:
      memory: {max: 16Gi, step: 1Gi}
  fixed:
    resources: {limits: {memory: 4Gi}}
`)
	for _, tc := range []struct {
		user string
		opts map[string]string
		want string // the key's size
	}{
		{"alice", map[string]string{}, ""},
		{"alice", map[string]string{OptMemory: "8Gi"}, "memory=8Gi"},
		{"alice", map[string]string{OptMemory: "7.5Gi", OptShareLevel: "connection"}, "memory=8Gi"},
		{"alice", map[string]string{OptMemory: "4Gi"}, ""},
		// The override's memory applies, its cpu not: s lets nobody choose
		// the CPU.
		{"carol", map[string]string{}, "memory=8Gi"},
		{"carol", map[string]string{OptMemory: "2Gi"}, "memory=2Gi"},
		// Neither applies to a profile without sizing, nor to GROUP.
		{"carol", map[string]string{OptProfile: "fixed"}, ""},
		{"carol", map[string]string{OptShareLevel: "group"}, ""},
	} {
		d, err := Resolve(c, auth.Identity{User: tc.user, Groups: []string{"g"}}, tc.opts, "sess")
		if err != nil || d.Key.Size != tc.want {
			t.Errorf("%s %v: size %q, %v; want %q", tc.user, tc.opts, d.Key.Size, err, tc.want)
		}
	}

	// Global defaults come after the override's; a default that does not
	// fit (above the maximum) falls through to the next one.
	g := testConfig(t, `
defaults: {profile: s, memory: 6Gi, cpu: "2"}
overrides:
  - users: [carol]
    defaults: {memory: 64Gi}
  - users: [dave]
    defaults: {memory: 12Gi}
profiles:
  s:
    resources:
      requests: {cpu: "1", memory: 4Gi}
      limits: {memory: 4Gi}
    sizing:
      memory: {max: 16Gi, step: 1Gi}
      cpu: {max: "4"}
  fixed:
    resources: {limits: {memory: 4Gi}}
`)
	for _, tc := range []struct {
		user string
		opts map[string]string
		want string
	}{
		{"alice", map[string]string{}, "cpu=2,memory=6Gi"},
		{"alice", map[string]string{OptMemory: "8Gi"}, "cpu=2,memory=8Gi"},
		{"alice", map[string]string{OptCPU: "1"}, "memory=6Gi"},
		{"carol", map[string]string{}, "cpu=2,memory=6Gi"},
		{"dave", map[string]string{}, "cpu=2,memory=12Gi"},
		{"alice", map[string]string{OptProfile: "fixed"}, ""},
		{"alice", map[string]string{OptShareLevel: "server"}, ""},
	} {
		d, err := Resolve(g, auth.Identity{User: tc.user, Groups: []string{"g"}}, tc.opts, "sess")
		if err != nil || d.Key.Size != tc.want {
			t.Errorf("%s %v: size %q, %v; want %q", tc.user, tc.opts, d.Key.Size, err, tc.want)
		}
	}
	for _, tc := range []struct {
		opts map[string]string
		want string
	}{
		{map[string]string{OptMemory: "32Gi"}, `not permitted: memory 32Gi is above the maximum 16Gi of profile "s"`},
		{map[string]string{OptCPU: "2"}, `profile "s" does not allow choosing the CPU`},
		{map[string]string{OptMemory: "8Gi", OptProfile: "fixed"}, `profile "fixed" does not allow choosing the engine size`},
		{map[string]string{OptMemory: "8Gi", OptShareLevel: "server"}, `allows choosing the engine size only with share level CONNECTION or USER`},
	} {
		_, err := Resolve(c, alice, tc.opts, "sess")
		if !errors.Is(err, ErrDenied) || !strings.Contains(err.Error(), tc.want) {
			t.Errorf("%v: error %v, want ErrDenied with %q", tc.opts, err, tc.want)
		}
		if err != nil && strings.Contains(err.Error(), "size not allowed") {
			t.Errorf("%v: internal error prefix in %q", tc.opts, err)
		}
	}
}
