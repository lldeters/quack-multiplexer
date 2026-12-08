package engine_test

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"quackmux/internal/config"
	"quackmux/internal/engine"
	"quackmux/internal/engine/fake"
	"quackmux/internal/metrics"
	"quackmux/internal/quacktest"
	"quackmux/internal/upstream"
	"quackmux/internal/wire"
)

const resetConfig = `
defaults: {profile: lake}
profiles:
  lake:
    resetOnIdle: true
  plain: {}
`

// The databases a fake engine of the tests starts with, as if its init SQL
// attached "init_db".
var startDatabases = append(slices.Clone(quacktest.DefaultDatabases), "init_db")

// newResetManager starts a manager with the control connection of the
// gateway (upstream.Client) and returns it with its metrics.
func newResetManager(t *testing.T, yaml string, prov *fake.Provider) (*engine.Manager, *metrics.Metrics) {
	t.Helper()
	return newResetManagerWith(t, yaml, prov, nil)
}

// newResetManagerWith is newResetManager with a hook that configures the
// manager before it starts.
func newResetManagerWith(t *testing.T, yaml string, prov *fake.Provider, setup func(*engine.Manager)) (*engine.Manager, *metrics.Metrics) {
	t.Helper()
	cfg, err := config.Parse([]byte("auth: {mode: none}\n" + yaml))
	if err != nil {
		t.Fatal(err)
	}
	if prov.OnLaunch == nil {
		prov.OnLaunch = func(_ string, srv *quacktest.Server) { srv.SetDatabases(startDatabases...) }
	}
	met := metrics.New()
	m := engine.NewManager(cfg, prov, slog.New(slog.NewTextHandler(io.Discard, nil)), met)
	m.SetSessionCloser(&closerRecorder{})
	m.SetDatabaseResetter(upstream.New(config.UpstreamConfig{
		DialTimeout: config.D(time.Second), ControlTimeout: config.D(5 * time.Second),
		MaxIdleConnsPerEngine: 4, IdleConnTimeout: config.D(time.Minute),
	}))
	if setup != nil {
		setup(m)
	}
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(func() {
		cancel()
		for _, id := range prov.IDs() {
			_ = prov.Terminate(context.Background(), id, "cleanup")
		}
	})
	if err := m.Start(ctx); err != nil {
		t.Fatal(err)
	}
	return m, met
}

// session acquires and commits a session of alice on the USER engine of
// profile and returns the engine id.
func session(t *testing.T, m *engine.Manager, profile string) string {
	t.Helper()
	k := userKey
	k.Profile = profile
	l, err := m.Acquire(context.Background(), k, "alice")
	if err != nil {
		t.Fatal(err)
	}
	l.Commit()
	return l.ID
}

// resets returns quackmux_engine_resets_total for profile and result.
func resets(t *testing.T, met *metrics.Metrics, profile, result string) float64 {
	t.Helper()
	families, err := met.Registry.Gather()
	if err != nil {
		t.Fatal(err)
	}
	for _, f := range families {
		if f.GetName() != "quackmux_engine_resets_total" {
			continue
		}
		for _, mt := range f.GetMetric() {
			labels := map[string]string{}
			for _, l := range mt.GetLabel() {
				labels[l.GetName()] = l.GetValue()
			}
			if labels["profile"] == profile && labels["result"] == result {
				return mt.GetCounter().GetValue()
			}
		}
	}
	return 0
}

// sent returns the SQL of the PREPARE requests an engine received.
func sent(srv *quacktest.Server) []string {
	var out []string
	for _, r := range srv.Received() {
		if r.Type == wire.TypePrepareRequest {
			out = append(out, r.SQL)
		}
	}
	return out
}

func view(t *testing.T, m *engine.Manager, id string) engine.View {
	t.Helper()
	v, ok := m.Get(id)
	if !ok {
		t.Fatalf("engine %s is gone", id)
	}
	return v
}

// The engine keeps the databases it started with and loses what a session
// attached, once its last session ended; nothing is detached while a
// session is open, and the engine stays.
func TestResetOnIdleDetachesWhatSessionsAttached(t *testing.T) {
	prov := fake.New()
	m, met := newResetManager(t, resetConfig, prov)
	id := session(t, m, "lake")
	if got := view(t, m, id).BaselineDatabases; !slices.Equal(got, slices.Sorted(slices.Values(startDatabases))) {
		t.Fatalf("baseline %v, want %v", got, startDatabases)
	}
	srv := prov.Server(id)
	srv.AttachDatabase("lake")
	srv.AttachDatabase(`with "quotes"`)
	if id2 := session(t, m, "lake"); id2 != id {
		t.Fatalf("second session on %s, want %s", id2, id)
	}

	m.DetachSession(id)
	m.Reconcile()
	time.Sleep(50 * time.Millisecond)
	if got := srv.Databases(); !slices.Contains(got, "lake") {
		t.Fatalf("a database was detached while a session was open: %v", got)
	}

	m.DetachSession(id)
	waitFor(t, "the reset", func() bool { return resets(t, met, "lake", "detached") == 1 })
	if got := srv.Databases(); !slices.Equal(got, startDatabases) {
		t.Fatalf("after the reset the engine lists %v, want %v", got, startDatabases)
	}
	if v := view(t, m, id); v.State != engine.StateReady || v.Resetting {
		t.Fatalf("engine after the reset: %+v", v)
	}
	if again := session(t, m, "lake"); again != id {
		t.Fatalf("a new session got engine %s, want the reset %s", again, id)
	}
	// Used, but nothing attached: the next reset only lists.
	m.DetachSession(id)
	waitFor(t, "a clean reset", func() bool { return resets(t, met, "lake", "clean") == 1 })
	if n := len(prov.IDs()); n != 1 {
		t.Fatalf("%d engines, want 1", n)
	}
}

// Without resetOnIdle, and on CONNECTION engines, the gateway sends the
// engine nothing of its own.
func TestNoResetWithoutResetOnIdle(t *testing.T) {
	prov := fake.New()
	m, met := newResetManager(t, resetConfig, prov)
	id := session(t, m, "plain")
	if v := view(t, m, id); v.BaselineDatabases != nil {
		t.Fatalf("baseline of a profile without resetOnIdle: %v", v.BaselineDatabases)
	}
	m.DetachSession(id)
	m.Reconcile()

	k := engine.Key{ShareLevel: engine.ShareConnection, Owner: "s1", Profile: "lake"}
	l, err := m.Acquire(context.Background(), k, "alice")
	if err != nil {
		t.Fatal(err)
	}
	l.Commit()
	m.DetachSession(l.ID)
	m.Reconcile()
	time.Sleep(50 * time.Millisecond)
	for _, e := range []string{id, l.ID} {
		if srv := prov.Server(e); srv != nil && len(sent(srv)) > 0 {
			t.Errorf("engine %s received %q", e, sent(srv))
		}
	}
	for _, r := range []string{"clean", "detached", "failed", "unknown_baseline"} {
		if n := resets(t, met, "plain", r) + resets(t, met, "lake", r); n != 0 {
			t.Errorf("%s resets: %v", r, n)
		}
	}
}

// A new session of the engine waits until the reset is done, and then
// finds the engine without the database of the previous session.
func TestNewSessionsWaitForTheReset(t *testing.T) {
	prov := fake.New()
	m, met := newResetManager(t, resetConfig, prov)
	id := session(t, m, "lake")
	srv := prov.Server(id)
	srv.AttachDatabase("lake")
	srv.SetPrepareDelay(200 * time.Millisecond) // listing, DETACH, listing

	m.DetachSession(id)
	if !view(t, m, id).Resetting {
		t.Fatal("the last session did not start the reset")
	}
	again := session(t, m, "lake")
	if again != id {
		t.Fatalf("the waiting session got %s, want %s", again, id)
	}
	if resets(t, met, "lake", "detached") != 1 || slices.Contains(srv.Databases(), "lake") {
		t.Fatalf("the session was handed out before the reset ended: %v", srv.Databases())
	}
}

// An engine whose reset fails is terminated; a session that waited for it
// gets a new engine.
func TestFailedResetTerminatesTheEngine(t *testing.T) {
	for name, breakIt := range map[string]func(*quacktest.Server){
		"DETACH refused":   func(s *quacktest.Server) { s.SetDetachError("quackmux_authorize: not allowed") },
		"DETACH ignored":   func(s *quacktest.Server) { s.SetDetachIgnored(true) },
		"listing refused":  func(s *quacktest.Server) { s.SetDatabasesError("Authorization callback failed") },
		"baseline missing": func(s *quacktest.Server) { s.SetDatabases("memory", "system", "temp", "lake") },
	} {
		t.Run(name, func(t *testing.T) {
			prov := fake.New()
			m, met := newResetManager(t, resetConfig, prov)
			id := session(t, m, "lake")
			srv := prov.Server(id)
			srv.AttachDatabase("lake")
			breakIt(srv)
			srv.SetPrepareDelay(100 * time.Millisecond)
			m.DetachSession(id)
			next := session(t, m, "lake")
			if next == id {
				t.Fatalf("the session got the engine whose reset failed")
			}
			if n := resets(t, met, "lake", "failed"); n != 1 {
				t.Fatalf("failed resets: %v", n)
			}
			if v, ok := m.Get(id); ok && v.State != engine.StateTerminating {
				t.Fatalf("engine after a failed reset: %+v", v)
			} else if ok && !strings.HasPrefix(v.Message, "reset failed: ") {
				t.Fatalf("message %q", v.Message)
			}
		})
	}
}

// A busy engine is not reset: the reset follows once the request ended.
func TestResetWaitsForRequestsInFlight(t *testing.T) {
	prov := fake.New()
	m, met := newResetManager(t, resetConfig, prov)
	id := session(t, m, "lake")
	prov.Server(id).AttachDatabase("lake")
	m.BeginRequest(id)
	m.DetachSession(id)
	m.Reconcile()
	if view(t, m, id).Resetting || resets(t, met, "lake", "detached") != 0 {
		t.Fatal("reset with a request in flight")
	}
	m.EndRequest(id)
	m.Reconcile()
	waitFor(t, "the reset", func() bool { return resets(t, met, "lake", "detached") == 1 })
}

// An engine whose databases cannot be listed within its startup timeout
// never takes sessions.
func TestBaselineFailureFailsTheEngine(t *testing.T) {
	prov := fake.New()
	prov.OnLaunch = func(_ string, srv *quacktest.Server) { srv.SetDatabasesError("Authorization callback failed: no") }
	m, _ := newResetManager(t, `
defaults: {profile: lake}
profiles:
  lake:
    resetOnIdle: true
    startupTimeout: 2s
`, prov)
	_, err := m.Acquire(context.Background(), engine.Key{ShareLevel: engine.ShareUser, Owner: "alice",
		Subdomain: "default", Profile: "lake"}, "alice")
	// The client's wait and the engine's startup timeout end together; either
	// way the client learns why.
	if err == nil || !strings.Contains(err.Error(), "listing the databases of the new engine failed") {
		t.Fatalf("got %v", err)
	}
	ids := prov.IDs()
	if len(ids) != 1 {
		t.Fatalf("engines %v", ids)
	}
	waitFor(t, "the engine to fail", func() bool {
		v, ok := m.Get(ids[0])
		return !ok || (v.State != engine.StateStarting && v.State != engine.StateReady)
	})
	if v, ok := m.Get(ids[0]); ok && !strings.Contains(v.Message, "startup timeout after 2s: reset: listing the databases") {
		t.Fatalf("engine message %q", v.Message)
	}
}

// Providers report an engine ready once its server answers; a hardened
// engine refuses the listing until its post-start SQL hardened it. The
// gateway keeps listing, and the engine takes sessions once that worked.
func TestBaselineWaitsForTheHardening(t *testing.T) {
	prov := fake.New()
	prov.OnLaunch = func(_ string, srv *quacktest.Server) {
		srv.SetDatabases(startDatabases...)
		srv.SetDatabasesError("quackmux_authorize: the engine is not hardened yet (post-start SQL); try again")
		time.AfterFunc(1500*time.Millisecond, func() { srv.SetDatabasesError("") })
	}
	m, _ := newResetManager(t, resetConfig, prov)
	id := session(t, m, "lake")
	v := view(t, m, id)
	if !slices.Equal(v.BaselineDatabases, slices.Sorted(slices.Values(startDatabases))) {
		t.Fatalf("baseline %v", v.BaselineDatabases)
	}
	if v.Message != "" {
		t.Fatalf("message of the ready engine: %q", v.Message)
	}
}

// An engine that a restarted gateway finds while it is not ready gets no
// baseline: sessions of the previous gateway may have attached databases.
// Without one it is terminated once it is idle after the recovery grace.
func TestRecoveredEngineTakesNoBaseline(t *testing.T) {
	prov1 := fake.New()
	prov1.FailRecord = errors.New("api down")
	m1, _ := newResetManager(t, resetConfig, prov1)
	id := session(t, m1, "lake")
	srv := prov1.Server(id)
	srv.AttachDatabase("lake")

	listings := func() int {
		n := 0
		for _, r := range sent(srv) {
			if r == wire.DatabasesSQL {
				n++
			}
		}
		return n
	}
	before := listings() // the baseline of the first gateway

	prov2 := fake.New()
	prov2.Adopt(prov1)
	prov2.SetPhase(id, engine.PhaseStarting) // its readiness probe failed for a moment
	m2, met2 := newResetManager(t, resetConfig, prov2)
	prov2.Emit(id, engine.PhaseReady, "")
	waitFor(t, "the engine to be ready", func() bool { return view(t, m2, id).State == engine.StateReady })
	if got := view(t, m2, id).BaselineDatabases; got != nil {
		t.Fatalf("a recovered engine took the baseline %v", got)
	}
	if n := listings(); n != before {
		t.Fatal("the restarted gateway listed the databases of the recovered engine")
	}
	later := time.Now().Add(10 * time.Minute)
	m2.SetClock(func() time.Time { return later })
	m2.Reconcile()
	if resets(t, met2, "lake", "unknown_baseline") != 1 {
		t.Fatal("the engine without baseline was not terminated")
	}
}

// A baseline that another gateway process records after this one found the
// engine (an HA leader that listed it while this one took over) is taken
// over from the instance.
func TestBaselineRecordedByAnotherGateway(t *testing.T) {
	prov1 := fake.New()
	prov1.FailRecord = errors.New("not yet")
	m1, _ := newResetManager(t, resetConfig, prov1)
	id := session(t, m1, "lake")

	prov2 := fake.New()
	prov2.Adopt(prov1)
	m2, _ := newResetManager(t, resetConfig, prov2)
	if got := view(t, m2, id).BaselineDatabases; got != nil {
		t.Fatalf("baseline before it was recorded: %v", got)
	}
	want := slices.Sorted(slices.Values(startDatabases))
	if err := prov2.RecordBaseline(context.Background(), id, want); err != nil {
		t.Fatal(err)
	}
	prov2.Emit(id, engine.PhaseReady, "")
	waitFor(t, "the recorded baseline", func() bool { return slices.Equal(view(t, m2, id).BaselineDatabases, want) })
}

// Sessions opened before this gateway process knew them (adoption after a
// restart) may not join an engine while it is reset, nor once a reset
// detached databases: what they attached may be gone. A clean reset
// changes nothing for them.
func TestAdoptionAroundAReset(t *testing.T) {
	prov := fake.New()
	m, met := newResetManager(t, resetConfig, prov)
	id := session(t, m, "lake")
	srv := prov.Server(id)
	m.DetachSession(id)
	waitFor(t, "a clean reset", func() bool { return resets(t, met, "lake", "clean") == 1 })
	if err := m.AttachAdopted(id, "from-before-1", "alice"); err != nil {
		t.Fatalf("adoption after a clean reset: %v", err)
	}

	srv.AttachDatabase("lake")
	srv.SetPrepareDelay(300 * time.Millisecond)
	m.DetachSession(id)
	if err := m.AttachAdopted(id, "from-before-2", "alice"); !errors.Is(err, engine.ErrEngineResetting) {
		t.Fatalf("adoption during the reset: %v", err)
	}
	waitFor(t, "the reset", func() bool { return resets(t, met, "lake", "detached") == 1 })
	if err := m.AttachAdopted(id, "from-before-3", "alice"); !errors.Is(err, engine.ErrEngineWasReset) {
		t.Fatalf("adoption after the reset detached databases: %v", err)
	}
	if v := view(t, m, id); v.Sessions != 0 {
		t.Fatalf("refused adoptions count as sessions: %d", v.Sessions)
	}
	if again := session(t, m, "lake"); again != id {
		t.Fatalf("a new session got %s, want %s", again, id)
	}
}

// A gateway that loses its leader lease while it lists the databases does
// not detach them: another replica may serve the engine by now. The engine
// stays, and the reset follows once the lease is fresh again.
func TestResetStopsWhenTheLeaseIsLost(t *testing.T) {
	prov := fake.New()
	var fresh atomic.Bool
	fresh.Store(true)
	m, met := newResetManagerWith(t, resetConfig, prov, func(m *engine.Manager) { m.SetFence(fresh.Load) })
	id := session(t, m, "lake")
	srv := prov.Server(id)
	srv.AttachDatabase("lake")
	srv.SetPrepareDelay(300 * time.Millisecond)
	m.DetachSession(id)
	if !view(t, m, id).Resetting {
		t.Fatal("the reset did not start")
	}
	fresh.Store(false)
	waitFor(t, "the reset to end", func() bool { return !view(t, m, id).Resetting })
	if !slices.Contains(srv.Databases(), "lake") {
		t.Fatal("detached without a fresh lease")
	}
	if v := view(t, m, id); v.State != engine.StateReady || resets(t, met, "lake", "failed") != 0 {
		t.Fatalf("engine after the aborted reset: %+v", v)
	}
	fresh.Store(true)
	m.Reconcile()
	waitFor(t, "the reset with a fresh lease", func() bool { return resets(t, met, "lake", "detached") == 1 })
}

// The baseline survives a gateway restart on the instance; an engine
// without one is terminated when it becomes idle instead of being reset.
func TestBaselineSurvivesARestart(t *testing.T) {
	for _, recorded := range []bool{true, false} {
		prov1 := fake.New()
		if !recorded {
			prov1.FailRecord = errors.New("api down")
		}
		m1, _ := newResetManager(t, resetConfig, prov1)
		id := session(t, m1, "lake")
		srv := prov1.Server(id)
		srv.AttachDatabase("lake")

		// The second gateway finds the engine with the session of the first
		// one still on it.
		prov2 := fake.New()
		prov2.Adopt(prov1)
		m2, met2 := newResetManager(t, resetConfig, prov2)
		v := view(t, m2, id)
		if recorded && !slices.Equal(v.BaselineDatabases, slices.Sorted(slices.Values(startDatabases))) {
			t.Fatalf("baseline after the restart: %v", v.BaselineDatabases)
		}
		// During the recovery grace nothing happens: the session may still
		// be adopted.
		m2.Reconcile()
		if v := view(t, m2, id); v.Resetting || v.State != engine.StateReady {
			t.Fatalf("engine during the recovery grace: %+v", v)
		}
		// After the recovery grace (3 min by default), before the idle
		// timeout (30 min).
		later := time.Now().Add(10 * time.Minute)
		m2.SetClock(func() time.Time { return later })
		m2.Reconcile()
		if recorded {
			waitFor(t, "the reset", func() bool { return resets(t, met2, "lake", "detached") == 1 })
			if got := srv.Databases(); !slices.Equal(got, startDatabases) {
				t.Fatalf("after the reset: %v", got)
			}
		} else {
			if resets(t, met2, "lake", "unknown_baseline") != 1 {
				t.Fatal("an engine without baseline was not counted")
			}
			if v, ok := m2.Get(id); ok && v.State != engine.StateTerminating {
				t.Fatalf("engine without baseline: %+v", v)
			}
		}
	}
}
