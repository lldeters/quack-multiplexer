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
