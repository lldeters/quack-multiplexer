package engine_test

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"sync/atomic"
	"testing"
	"time"

	"quackmux/internal/config"
	"quackmux/internal/engine"
	"quackmux/internal/engine/fake"
	"quackmux/internal/metrics"
)

// fencedYAML keeps the reconcile loop out of the way (the tests call
// Reconcile themselves) and gives engines a long startup budget.
const fencedYAML = `
engine:
  checkInterval: 1h
  startupTimeout: 5m
profiles:
  default:
    warmPool: {size: 1}
  cold: {}
`

// startFenced starts a manager on prov with fence set before Start, like
// cmd/quackmux does. It returns the cancel function of the manager's
// context (the end of the leadership).
func startFenced(t *testing.T, yaml string, prov engine.Provider, now func() time.Time, fence func() bool) (*engine.Manager, context.CancelFunc) {
	t.Helper()
	cfg, err := config.Parse([]byte("auth: {mode: none}\n" + yaml))
	if err != nil {
		t.Fatal(err)
	}
	m := engine.NewManager(cfg, prov, slog.New(slog.NewTextHandler(io.Discard, nil)), metrics.New())
	if now != nil {
		m.SetClock(now)
	}
	m.SetSessionCloser(&closerRecorder{})
	m.SetFence(fence)
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	if err := m.Start(ctx); err != nil {
		t.Fatal(err)
	}
	return m, cancel
}

var (
	coldKey = engine.Key{ShareLevel: engine.ShareUser, Owner: "alice", Subdomain: "default", Profile: "cold"}
	connKey = engine.Key{ShareLevel: engine.ShareConnection, Owner: "sess-1", Subdomain: "default", Profile: "default"}
)

// NHA-4: without leader election a deleted or evicted gateway pod is
// replaced at once, and the old process drains while the new one serves.
// The new process launches a CONNECTION engine for a session it opened;
// the old process registers it as an adopted engine, long after its own
// recovery grace, and sees it idle (no session of its own). Once it shuts
// down (the fence reports false) it must not terminate that engine, nor
// any other.
func TestStoppingGatewayLeavesAdoptedEngineAlone(t *testing.T) {
	prov := fake.New()
	clock := newTestClock()
	var stopping atomic.Bool
	m, _ := startFenced(t, "engine: {checkInterval: 1h}\n", prov, clock.Now, func() bool { return !stopping.Load() })
	t.Cleanup(func() {
		for _, id := range prov.IDs() {
			_ = prov.Terminate(context.Background(), id, "cleanup")
		}
	})
	// An engine of this process that is idle for longer than its limit, and
	// one that failed long ago: both are due for termination.
	idle, err := m.Acquire(context.Background(), userKey, "alice")
	if err != nil {
		t.Fatal(err)
	}
	idle.Release()
	failedSrv := prov.AddReady("fake-USER-failed", engine.Key{ShareLevel: engine.ShareUser, Owner: "carol",
		Subdomain: "default", Profile: "default"}, "tok")
	t.Cleanup(failedSrv.Close)
	prov.Emit("fake-USER-failed", engine.PhaseFailed, "OOMKilled")
	clock.Advance(2 * time.Hour) // far beyond engine.recoveryGrace and the idle timeouts

	stopping.Store(true) // SIGTERM
	// Meanwhile the replacement launched a CONNECTION engine; this process
	// learns of it through the provider's events.
	const adopted = "fake-CONNECTION-other-process"
	srv := prov.AddReady(adopted, connKey, "tok")
	t.Cleanup(srv.Close)
	prov.Emit(adopted, engine.PhaseReady, "")
	waitFor(t, "the adopted engine registered", func() bool {
		v, ok := m.Get(adopted)
		return ok && v.Recovered && v.State == engine.StateReady
	})
	waitFor(t, "the failed engine registered", func() bool {
		v, ok := m.Get("fake-USER-failed")
		return ok && v.State == engine.StateFailed
	})

	for i := 0; i < 5; i++ {
		clock.Advance(time.Minute)
		m.Reconcile()
	}
	time.Sleep(50 * time.Millisecond) // a termination would run in the background
	for _, id := range []string{adopted, idle.ID, "fake-USER-failed"} {
		v, ok := m.Get(id)
		if !ok || v.State == engine.StateTerminating {
			t.Fatalf("the stopping gateway terminated engine %s: %+v (found %v)", id, v, ok)
		}
		if prov.Server(id) == nil {
			t.Fatalf("the stopping gateway stopped engine %s", id)
		}
	}

	// The control: the same Reconcile without the fence terminates the
	// adopted engine at once (CONNECTION engines have no idle time, and the
	// recovery grace of the manager ended long ago). That is what the fence
	// prevents during the overlap.
	stopping.Store(false)
	m.Reconcile()
	waitFor(t, "the unfenced Reconcile to stop the adopted engine", func() bool { return prov.Server(adopted) == nil })
}

// launchAttempts counts every Launch call, also those the fake provider
// refuses.
type launchAttempts struct {
	*fake.Provider
	n atomic.Int64
}

func (p *launchAttempts) Launch(ctx context.Context, req engine.LaunchRequest) (engine.Instance, error) {
	p.n.Add(1)
	return p.Provider.Launch(ctx, req)
}

// While the fence reports false, the manager calls Launch for no profile and
// claims no warm engine: Acquire fails with ErrNotLeader, and Reconcile
// refills no warm pool. Engines that serve the key are still handed out.
func TestFencedManagerLaunchesNothing(t *testing.T) {
	prov := &launchAttempts{Provider: fake.New()}
	t.Cleanup(func() {
		for _, id := range prov.IDs() {
			_ = prov.Provider.Terminate(context.Background(), id, "cleanup")
		}
	})
	var fresh atomic.Bool
	m, _ := startFenced(t, fencedYAML, prov, nil, fresh.Load)

	for _, key := range []engine.Key{coldKey, connKey} {
		if _, err := m.Acquire(context.Background(), key, "alice"); !errors.Is(err, engine.ErrNotLeader) {
			t.Fatalf("Acquire(%s) while fenced: %v, want ErrNotLeader", key, err)
		}
	}
	m.Reconcile() // the warm pool of "default" is empty
	time.Sleep(50 * time.Millisecond)
	if n := prov.n.Load(); n != 0 {
		t.Fatalf("Launch was called %d times while the fence reported false", n)
	}
	if views := m.List(); len(views) != 0 {
		t.Fatalf("engines registered while fenced: %+v", views)
	}

	// With the fence true: an engine of the cold profile and a warm one.
	fresh.Store(true)
	lease, err := m.Acquire(context.Background(), coldKey, "alice")
	if err != nil {
		t.Fatal(err)
	}
	lease.Commit()
	m.Reconcile()
	waitFor(t, "the warm engine ready", func() bool {
		for _, v := range m.List() {
			if v.Warm && v.State == engine.StateReady {
				return true
			}
		}
		return false
	})
	launched := prov.n.Load()

	fresh.Store(false)
	// The engine that serves the key is still handed out ...
	again, err := m.Acquire(context.Background(), coldKey, "alice")
	if err != nil || again.ID != lease.ID {
		t.Fatalf("Acquire of a key whose engine serves, while fenced: %v (%v)", err, again)
	}
	again.Release()
	// ... but the warm engine is not claimed, and nothing is launched.
	if _, err := m.Acquire(context.Background(), connKey, "alice"); !errors.Is(err, engine.ErrNotLeader) {
		t.Fatalf("Acquire of a CONNECTION key while fenced: %v, want ErrNotLeader", err)
	}
	for _, v := range m.List() {
		if v.Profile == "default" && !v.Warm {
			t.Fatalf("the warm engine was claimed while fenced: %+v", v)
		}
	}
	if n := prov.n.Load(); n != launched {
		t.Fatalf("Launch was called %d more times while the fence reported false", n-launched)
	}
}

// gatedLaunch holds every Launch until the test lets it pass, like a launch
// that waits for the API server's rate limiter.
type gatedLaunch struct {
	*fake.Provider
	entered chan engine.LaunchRequest
	gate    chan struct{}
}

func (p *gatedLaunch) Launch(ctx context.Context, req engine.LaunchRequest) (engine.Instance, error) {
	p.entered <- req
	<-p.gate
	return p.Provider.Launch(ctx, req)
}

// Every launch carries the fence, also one of a profile without
// persistence: a fence that turns false while the launch is under way stops
// it before the instance is created, and the waiting session gets
// ErrNotLeader (not an engine failure).
func TestLaunchFenceForEveryProfile(t *testing.T) {
	prov := &gatedLaunch{Provider: fake.New(), entered: make(chan engine.LaunchRequest, 1), gate: make(chan struct{})}
	var fresh atomic.Bool
	fresh.Store(true)
	m, _ := startFenced(t, fencedYAML, prov, nil, fresh.Load)
	done := make(chan error, 1)
	go func() {
		_, err := m.Acquire(context.Background(), coldKey, "alice")
		done <- err
	}()
	req := <-prov.entered
	if req.Fence == nil || !req.Fence() {
		t.Fatal("the launch of a profile without persistence carries no fence")
	}
	fresh.Store(false) // the lease went stale, or the shutdown began
	close(prov.gate)
	if err := <-done; !errors.Is(err, engine.ErrNotLeader) {
		t.Fatalf("Acquire whose launch was fenced: %v, want ErrNotLeader", err)
	}
	if prov.Launches() != 0 || prov.FencedLaunches() != 1 {
		t.Fatalf("instances created: %d, launches refused: %d; want 0 and 1", prov.Launches(), prov.FencedLaunches())
	}
	waitFor(t, "the fenced engine removed", func() bool { return len(m.List()) == 0 })
}

// HA-5: a session that waits for its engine to start gives up with
// ErrNotLeader as soon as the context of Start ends (the leadership ended),
// instead of waiting until the startup timeout or the process exits. Its
// reservation is released, and no engine is launched any more.
func TestWaitEndsWithTheLeadership(t *testing.T) {
	prov := fake.New()
	prov.NeverReady = true
	t.Cleanup(func() {
		for _, id := range prov.IDs() {
			_ = prov.Terminate(context.Background(), id, "cleanup")
		}
	})
	m, cancel := startFenced(t, fencedYAML, prov, nil, func() bool { return true })
	done := make(chan error, 1)
	go func() {
		_, err := m.Acquire(context.Background(), coldKey, "alice")
		done <- err
	}()
	var id string
	waitFor(t, "the session waiting for its engine", func() bool {
		for _, v := range m.List() {
			if v.State == engine.StateStarting && v.Reserved == 1 {
				id = v.ID
				return true
			}
		}
		return false
	})

	cancel() // the leadership ended
	select {
	case err := <-done:
		if !errors.Is(err, engine.ErrNotLeader) {
			t.Fatalf("Acquire after the leadership ended: %v, want ErrNotLeader", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("Acquire still waits for the engine after the leadership ended")
	}
	if v, ok := m.Get(id); !ok || v.Reserved != 0 {
		t.Fatalf("the reservation was not released: %+v (found %v)", v, ok)
	}
	if prov.Server(id) == nil {
		t.Fatal("the starting engine was stopped; the next leader adopts it")
	}

	// A connect that comes later neither waits nor launches.
	launches := prov.Launches()
	if _, err := m.Acquire(context.Background(), engine.Key{ShareLevel: engine.ShareUser, Owner: "bob",
		Subdomain: "default", Profile: "cold"}, "bob"); !errors.Is(err, engine.ErrNotLeader) {
		t.Fatalf("Acquire after the leadership ended: %v, want ErrNotLeader", err)
	}
	if prov.Launches() != launches || prov.FencedLaunches() != 0 {
		t.Fatalf("Launch was called after the leadership ended")
	}
}

// When the leadership ends while a session waits for its engine, only the
// CONNECTION engine that the session launched is terminated: its key names
// the session id of this process, which the gateway that serves next never
// sees (it opens the relayed handshake as a session of its own), so it would
// only idle there and count against the user's engine limits. Engines of the
// other share levels keep starting: the next gateway finds them by their key.
func TestWaitEndingWithLeadershipTerminatesOnlyOwnConnectionEngine(t *testing.T) {
	for _, tc := range []struct {
		key        engine.Key
		terminated bool
	}{
		{engine.Key{ShareLevel: engine.ShareConnection, Owner: "sess-1", Subdomain: "default", Profile: "cold"}, true},
		{coldKey, false},
		{engine.Key{ShareLevel: engine.ShareGroup, Owner: "analysts", Subdomain: "default", Profile: "cold"}, false},
		{engine.Key{ShareLevel: engine.ShareServer, Subdomain: "default", Profile: "cold"}, false},
	} {
		t.Run(string(tc.key.ShareLevel), func(t *testing.T) {
			prov := fake.New()
			prov.NeverReady = true
			t.Cleanup(func() {
				for _, id := range prov.IDs() {
					_ = prov.Terminate(context.Background(), id, "cleanup")
				}
			})
			m, cancel := startFenced(t, fencedYAML, prov, nil, func() bool { return true })
			done := make(chan error, 1)
			go func() {
				_, err := m.Acquire(context.Background(), tc.key, "alice")
				done <- err
			}()
			var id string
			// The provider must hold the engine before the leadership ends:
			// a launch that the fence refuses removes the record for every
			// share level, which is not what this test is about.
			waitFor(t, "the session waiting for its launched engine", func() bool {
				for _, v := range m.List() {
					if v.State == engine.StateStarting && v.Reserved == 1 && prov.Server(v.ID) != nil {
						id = v.ID
						return true
					}
				}
				return false
			})

			cancel() // the leadership ended
			select {
			case err := <-done:
				if !errors.Is(err, engine.ErrNotLeader) {
					t.Fatalf("Acquire after the leadership ended: %v, want ErrNotLeader", err)
				}
			case <-time.After(10 * time.Second):
				t.Fatal("Acquire still waits for the engine after the leadership ended")
			}
			if tc.terminated {
				waitFor(t, "the session's own CONNECTION engine stopped", func() bool { return prov.Server(id) == nil })
				if v, ok := m.Get(id); ok && v.State != engine.StateTerminating {
					t.Fatalf("engine %s is %s, want TERMINATING", id, v.State)
				}
				return
			}
			time.Sleep(50 * time.Millisecond) // a termination would run in the background
			if prov.Server(id) == nil {
				t.Fatalf("the %s engine was stopped; the next leader finds it by its key", tc.key.ShareLevel)
			}
			if v, ok := m.Get(id); !ok || v.State != engine.StateStarting || v.Reserved != 0 {
				t.Fatalf("engine %+v (found %v): want STARTING without a reservation", v, ok)
			}
		})
	}
}

// gatedClaim holds every Claim until the test lets it pass, like a claim
// that waits for the API server.
type gatedClaim struct {
	*fake.Provider
	entered chan string
	gate    chan struct{}
}

func (p *gatedClaim) Claim(ctx context.Context, id string, key engine.Key, user string) error {
	p.entered <- id
	<-p.gate
	return p.Provider.Claim(ctx, id, key, user)
}

// A warm engine claimed while the leadership ends is READY already: the
// session uses it (it is persisted for the session, and its handshake goes on
// here), instead of giving up at random (select between a ready engine and
// the end of the leadership) and leaving the claimed engine behind.
func TestClaimedReadyEngineIsUsedWhenTheLeadershipEnds(t *testing.T) {
	prov := &gatedClaim{Provider: fake.New(), entered: make(chan string, 1), gate: make(chan struct{})}
	t.Cleanup(func() {
		for _, id := range prov.IDs() {
			_ = prov.Provider.Terminate(context.Background(), id, "cleanup")
		}
	})
	m, cancel := startFenced(t, fencedYAML, prov, nil, func() bool { return true })
	m.Reconcile() // fills the warm pool of "default"
	waitFor(t, "the warm engine ready", func() bool {
		for _, v := range m.List() {
			if v.Warm && v.State == engine.StateReady {
				return true
			}
		}
		return false
	})
	type result struct {
		lease *engine.Lease
		err   error
	}
	done := make(chan result, 1)
	go func() {
		l, err := m.Acquire(context.Background(), connKey, "alice")
		done <- result{l, err}
	}()
	warm := <-prov.entered
	cancel() // the leadership ends while the claim is under way
	waitFor(t, "the end of the leadership", func() bool {
		_, err := m.Acquire(context.Background(), engine.Key{ShareLevel: engine.ShareUser, Owner: "bob",
			Subdomain: "default", Profile: "cold"}, "bob")
		return errors.Is(err, engine.ErrNotLeader)
	})
	close(prov.gate)
	r := <-done
	if r.err != nil {
		t.Fatalf("Acquire of a claimed READY engine after the leadership ended: %v", r.err)
	}
	if r.lease.ID != warm {
		t.Fatalf("lease on %s, want the claimed engine %s", r.lease.ID, warm)
	}
	r.lease.Commit()
	if prov.Server(warm) == nil {
		t.Fatal("the claimed engine was stopped")
	}
	if v, _ := m.Get(warm); v.State != engine.StateReady || v.Sessions != 1 {
		t.Fatalf("claimed engine %+v: want READY with the session", v)
	}
}
