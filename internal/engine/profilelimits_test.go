package engine_test

import (
	"context"
	"errors"
	"strings"
	"testing"

	"quackmux/internal/engine"
	"quackmux/internal/engine/fake"
)

// acquireUser acquires a USER engine of profile for owner and subdomain.
func acquireUser(m *engine.Manager, owner, subdomain, profile string) (*engine.Lease, error) {
	k := engine.Key{ShareLevel: engine.ShareUser, Owner: owner, Subdomain: subdomain, Profile: profile}
	return m.Acquire(context.Background(), k, owner)
}

// wantProfileLimit checks that err is the limit of field, with a message
// that names the profile.
func wantProfileLimit(t *testing.T, err error, profile, field string) {
	t.Helper()
	if !errors.Is(err, engine.ErrLimit) {
		t.Fatalf("got %v, want %v", err, engine.ErrLimit)
	}
	for _, s := range []string{"engine limit reached for profile " + profile, "profiles." + profile + "." + field} {
		if !strings.Contains(err.Error(), s) {
			t.Errorf("error %q does not contain %q", err, s)
		}
	}
}

func TestProfileMaxEngines(t *testing.T) {
	m, _ := newManager(t, `
profiles:
  default: {}
  xl: {maxEngines: 2}
`, fake.New())
	for _, owner := range []string{"a", "b"} {
		if _, err := acquireUser(m, owner, "default", "xl"); err != nil {
			t.Fatal(err)
		}
	}
	_, err := acquireUser(m, "c", "default", "xl")
	wantProfileLimit(t, err, "xl", "maxEngines")
	// Other profiles and the engines that exist are not affected.
	if _, err := acquireUser(m, "c", "default", "default"); err != nil {
		t.Fatalf("default profile: %v", err)
	}
	if _, err := acquireUser(m, "a", "default", "xl"); err != nil {
		t.Fatalf("existing xl engine of a: %v", err)
	}
	// A terminated engine frees its place.
	for _, v := range m.List() {
		if v.Profile == "xl" && v.Owner == "b" {
			if err := m.Terminate(v.ID, "test"); err != nil {
				t.Fatal(err)
			}
		}
	}
	if _, err := acquireUser(m, "c", "default", "xl"); err != nil {
		t.Fatalf("after a termination: %v", err)
	}
}

func TestProfileMaxEnginesPerUser(t *testing.T) {
	m, _ := newManager(t, `
limits: {maxEnginesPerUser: 4}
profiles:
  default: {}
  xl: {maxEnginesPerUser: 1}
`, fake.New())
	if _, err := acquireUser(m, "alice", "one", "xl"); err != nil {
		t.Fatal(err)
	}
	_, err := acquireUser(m, "alice", "two", "xl")
	wantProfileLimit(t, err, "xl", "maxEnginesPerUser")
	if _, err := acquireUser(m, "bob", "one", "xl"); err != nil {
		t.Fatalf("another user: %v", err)
	}
	for _, sub := range []string{"one", "two", "three"} {
		if _, err := acquireUser(m, "alice", sub, "default"); err != nil {
			t.Fatalf("default profile, subdomain %s: %v", sub, err)
		}
	}
	// The global limit counts the xl engine too.
	_, err = acquireUser(m, "alice", "four", "default")
	if !errors.Is(err, engine.ErrLimit) || !strings.Contains(err.Error(), "limits.maxEnginesPerUser") {
		t.Fatalf("got %v, want limits.maxEnginesPerUser", err)
	}
}

// Warm engines count towards the profile's maxEngines; a claimed one counts
// towards the user's maxEnginesPerUser of the profile.
func TestProfileLimitsWithWarmPool(t *testing.T) {
	prov := fake.New()
	m, _ := newManager(t, `
profiles:
  default:
    warmPool: {size: 1}
    maxEngines: 2
    maxEnginesPerUser: 1
`, prov)
	warm := func() int {
		n := 0
		for _, v := range m.List() {
			if v.Warm && v.State == engine.StateReady {
				n++
			}
		}
		return n
	}
	m.Reconcile()
	waitFor(t, "a warm engine", func() bool { return warm() == 1 })

	conn := func(owner, user string) (*engine.Lease, error) {
		k := engine.Key{ShareLevel: engine.ShareConnection, Owner: owner, Subdomain: "default", Profile: "default"}
		return m.Acquire(context.Background(), k, user)
	}
	if _, err := conn("s1", "alice"); err != nil {
		t.Fatal(err)
	}
	// alice has her engine of the profile: no second one, warm or not.
	_, err := conn("s2", "alice")
	wantProfileLimit(t, err, "default", "maxEnginesPerUser")

	// The pool refills up to maxEngines: one claimed, one warm.
	m.Reconcile()
	waitFor(t, "a new warm engine", func() bool { return warm() == 1 })
	if _, err := conn("s3", "bob"); err != nil {
		t.Fatalf("bob claims the warm engine: %v", err)
	}
	m.Reconcile()
	if n := len(m.List()); n != 2 {
		t.Fatalf("%d engines, want 2: the refill must respect maxEngines", n)
	}
	_, err = conn("s4", "carol")
	wantProfileLimit(t, err, "default", "maxEngines")
}

// A profile that inherits a limit through extends shares it with the
// profile that sets it: the transitional name large adds no engines of
// size l. A profile that sets the limit itself counts on its own.
func TestProfileLimitsAreSharedWithInheritingProfiles(t *testing.T) {
	m, _ := newManager(t, `
profiles:
  default: {}
  l: {maxEngines: 3, maxEnginesPerUser: 2}
  large: {extends: l}
  l-own: {extends: l, maxEngines: 1, maxEnginesPerUser: 1}
`, fake.New())
	if _, err := acquireUser(m, "alice", "one", "l"); err != nil {
		t.Fatal(err)
	}
	if _, err := acquireUser(m, "alice", "two", "large"); err != nil {
		t.Fatal(err)
	}
	_, err := acquireUser(m, "alice", "three", "large")
	if !errors.Is(err, engine.ErrLimit) || !strings.Contains(err.Error(), "engine limit reached for profile large") ||
		!strings.Contains(err.Error(), "(profiles.l.maxEnginesPerUser)") {
		t.Errorf("error %q does not name the profile that sets the limit", err)
	}
	if _, err := acquireUser(m, "bob", "one", "l"); err != nil {
		t.Fatal(err)
	}
	_, err = acquireUser(m, "carol", "one", "large")
	if !errors.Is(err, engine.ErrLimit) || !strings.Contains(err.Error(), "engine limit reached for profile large") ||
		!strings.Contains(err.Error(), "3 engines running (profiles.l.maxEngines)") {
		t.Errorf("error %q does not count the engines of l and large together", err)
	}
	// l-own sets its own limits and is not part of l's budget.
	if _, err := acquireUser(m, "carol", "one", "l-own"); err != nil {
		t.Fatalf("l-own: %v", err)
	}
	_, err = acquireUser(m, "dave", "one", "l-own")
	wantProfileLimit(t, err, "l-own", "maxEngines")
}

// A draining engine takes no new sessions, so it does not count against the
// per-user limits: a user whose engine is being replaced gets a new one.
// The profile's maxEngines still counts it.
func TestDrainingEnginesDoNotCountPerUser(t *testing.T) {
	m, _ := newManager(t, `
limits: {maxEnginesPerUser: 1}
profiles:
  default: {}
  xl: {maxEngines: 2, maxEnginesPerUser: 1}
`, fake.New())
	l, err := acquireUser(m, "alice", "default", "xl")
	if err != nil {
		t.Fatal(err)
	}
	l.Commit() // a session stays on the old engine while it drains
	if err := m.Drain(l.ID, "test"); err != nil {
		t.Fatal(err)
	}
	l2, err := acquireUser(m, "alice", "default", "xl")
	if err != nil {
		t.Fatalf("new engine while the old one drains: %v", err)
	}
	if l2.ID == l.ID {
		t.Fatalf("got the draining engine %s", l.ID)
	}
	l2.Commit()
	if err := m.Drain(l2.ID, "test"); err != nil {
		t.Fatal(err)
	}
	// Two engines of xl hold resources: maxEngines refuses a third.
	_, err = acquireUser(m, "alice", "default", "xl")
	wantProfileLimit(t, err, "xl", "maxEngines")
}

// A profile's idleTimeout applies to its USER, GROUP and SERVER engines;
// a CONNECTION engine still ends with its session.
func TestProfileIdleTimeoutSparesConnectionEngines(t *testing.T) {
	m, _ := newManager(t, `
profiles:
  default: {}
  l: {idleTimeout: 15m, maxEnginesPerUser: 1}
`, fake.New())
	k := engine.Key{ShareLevel: engine.ShareConnection, Owner: "session-1", Profile: "l"}
	l, err := m.Acquire(context.Background(), k, "alice")
	if err != nil {
		t.Fatal(err)
	}
	l.Commit()
	m.DetachSession(l.ID)
	m.Reconcile()
	for _, v := range m.List() {
		if v.ID == l.ID && v.State != engine.StateTerminating {
			t.Fatalf("CONNECTION engine of l after its session: %s, want %s", v.State, engine.StateTerminating)
		}
	}
	// The next ATTACH of the user gets a new engine at once.
	k.Owner = "session-2"
	if _, err := m.Acquire(context.Background(), k, "alice"); err != nil {
		t.Fatalf("next CONNECTION session: %v", err)
	}
}
