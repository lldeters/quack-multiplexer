package proxy_test

import (
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"quackmux/internal/engine"
	"quackmux/internal/engine/fake"
	"quackmux/internal/wire"
)

// A gateway without leader election that shuts down drains its requests
// while its replacement may already serve the clients (an evicted pod is
// replaced at once): the clients' heartbeats reach the new process. The old
// process fences its background work (cmd/quackmux): Reap closes no
// session and disconnects nothing, Reconcile stops no engine. It keeps the
// engine lease of a session whose request still runs alive, however long
// the drain takes, so that the request does not lose its connection.
func TestStoppingGatewayOnlyKeepsDrainingSessionsAlive(t *testing.T) {
	h := newHarness(t, "", nil)
	var stopping atomic.Bool
	notStopping := func() bool { return !stopping.Load() }
	h.sessions.SetFence(notStopping)
	h.engines.SetFence(notStopping)
	busy := h.connect("tok?user=alice", nil)
	idle := h.connect("tok?user=bob&share_level=connection", nil)
	busyEngine, idleEngine := h.sessionEngine(busy), h.sessionEngine(idle)
	busySrv, idleSrv := h.prov.Server(busyEngine), h.prov.Server(idleEngine)
	busySrv.Now, idleSrv.Now = h.clock.Now, h.clock.Now
	launches := h.prov.Launches()

	u := wire.Hugeint{Upper: 3, Lower: 4}
	done := make(chan []byte, 1)
	go func() { done <- h.prepare(busy, "SLEEP 60000", u) }()
	eventually(t, "the query in flight", func() bool {
		vs := h.sessions.List("alice", "")
		return len(vs) == 1 && vs[0].InFlight == 1
	})

	stopping.Store(true) // SIGTERM
	// 61 minutes of drain without a client heartbeat: the session's
	// heartbeat lease (60s) and the engine lease (1h) both run out unless
	// the gateway renews the latter.
	for i := 0; i < 61; i++ {
		h.clock.Advance(time.Minute)
		h.sessions.Reap()
		h.engines.Reconcile()
		h.sessions.Wait()
	}
	// The client ends its query, which still runs through this process.
	eventually(t, "the CANCEL of the query", func() bool {
		return respType(t, h.cancelQuery(busy, u)) == wire.TypeSuccessResponse
	})
	mustError(t, <-done, "")
	// The engine connection survived the drain.
	mustType(t, h.query(busy, "SELECT 1"), wire.TypePrepareResponse)

	// One keep-alive every third of the engine lease (20m), counted from
	// when the request was sent: at 21 and 42 minutes.
	if n := busySrv.CountType(wire.TypeHeartbeatRequest); n < 2 {
		t.Errorf("%d engine keep-alives during a 61-minute drain of a request, want at least 2", n)
	}
	if n := idleSrv.CountType(wire.TypeHeartbeatRequest); n != 0 {
		t.Errorf("%d engine keep-alives for a session without requests in flight while fenced, want 0", n)
	}
	for _, srv := range []string{busyEngine, idleEngine} {
		if n := h.prov.Server(srv).CountType(wire.TypeDisconnect); n != 0 {
			t.Fatalf("the stopping gateway sent %d DISCONNECT(s) to engine %s", n, srv)
		}
		if v, ok := h.engines.Get(srv); !ok || v.State != engine.StateReady {
			t.Fatalf("the stopping gateway changed engine %s: %+v (found %v)", srv, v, ok)
		}
	}
	if n := h.sessions.Count(); n != 2 {
		t.Fatalf("the stopping gateway closed sessions: %d open, want 2", n)
	}
	if h.prov.Launches() != launches {
		t.Fatal("the stopping gateway launched an engine")
	}

	// The control: unfenced, the same Reap closes the idle session on its
	// engine (its heartbeat lease ran out long ago).
	stopping.Store(false)
	h.sessions.Reap()
	h.sessions.Wait()
	if n := idleSrv.CountType(wire.TypeDisconnect); n != 1 || len(h.sessions.List("bob", "")) != 0 {
		t.Fatalf("unfenced Reap: %d DISCONNECT(s) of the idle session, %d of its sessions open; want 1 and 0",
			n, len(h.sessions.List("bob", "")))
	}
}

// A handshake that needs an engine while this gateway may not start one
// (a stale lease, or the shutdown began) gets a retryable connection
// error. Launch is never called, and nothing is left reserved.
func TestConnectRefusedWhileFenced(t *testing.T) {
	h := newHarness(t, "", nil)
	var fresh atomic.Bool
	h.engines.SetFence(fresh.Load)

	e := h.connectErr("tok?user=alice", nil)
	if e.ExceptionType != wire.ExceptionConnection || e.MustInvalidate {
		t.Fatalf("error %+v: want a connection error without must_invalidate", e)
	}
	if want := "this gateway is handing over to another gateway or shutting down; the connection was not opened, try again"; !strings.Contains(e.Message, want) {
		t.Fatalf("error %q does not contain %q", e.Message, want)
	}
	if h.prov.Launches() != 0 || h.prov.FencedLaunches() != 0 {
		t.Fatalf("Launch called while fenced: %d launched, %d refused", h.prov.Launches(), h.prov.FencedLaunches())
	}
	if got := counter(t, h.met, "quackmux_connect_failures_total", "reason", "not_ready"); got != 1 {
		t.Fatalf("connect failures with reason not_ready: %v, want 1", got)
	}
	// outcome="not_leader" is the alarm for Quack traffic that reaches a
	// follower; a gateway that hands over must not raise it.
	if got := counter(t, h.met, "quackmux_requests_total", "outcome", "not_leader"); got != 0 {
		t.Fatalf("requests with outcome not_leader: %v, want 0", got)
	}
	if vs := h.engines.List(); len(vs) != 0 {
		t.Fatalf("engines registered: %+v", vs)
	}

	// Sent again to a gateway that may start engines, it succeeds.
	fresh.Store(true)
	c := h.connect("tok?user=alice", nil)
	mustType(t, h.query(c, "SELECT 1"), wire.TypePrepareResponse)
}

// HA-5: a handshake that waits for its engine to start when the leadership
// ends (the context of the engine manager's Start) is answered at once with
// the retryable error, instead of hanging until the startup timeout or the
// process exits. Its engine and session reservations are released; the
// engine keeps starting for the next leader.
func TestConnectWaitingForEngineEndsWithLeadership(t *testing.T) {
	prov := fake.New()
	prov.NeverReady = true
	h := newHarness(t, "engine: {startupTimeout: 5m}\n", prov)
	done := make(chan []byte, 1)
	go func() { done <- h.post(connectMsg("tok?user=alice"), nil) }()
	var id string
	eventually(t, "the handshake waiting for its engine", func() bool {
		for _, v := range h.engines.List() {
			if v.State == engine.StateStarting && v.Reserved == 1 {
				id = v.ID
				return true
			}
		}
		return false
	})

	h.cancel() // the leadership ended
	var body []byte
	select {
	case body = <-done:
	case <-time.After(20 * time.Second):
		t.Fatal("the handshake still waits after the leadership ended")
	}
	e := mustError(t, body, "this gateway is handing over to another gateway or shutting down")
	if e.ExceptionType != wire.ExceptionConnection {
		t.Fatalf("error %+v: want a connection error", e)
	}
	if got := counter(t, h.met, "quackmux_connect_failures_total", "reason", "not_ready"); got != 1 {
		t.Fatalf("connect failures with reason not_ready: %v, want 1", got)
	}
	if v, ok := h.engines.Get(id); !ok || v.Reserved != 0 || v.Sessions != 0 {
		t.Fatalf("engine reservation not released: %+v (found %v)", v, ok)
	}
	if prov.Server(id) == nil {
		t.Fatal("the starting engine was stopped")
	}
	// The session slot is free again: limits.maxSessions per user 1 admits
	// a new reservation.
	r, err := h.sessions.Reserve("alice", 1)
	if err != nil {
		t.Fatalf("the session reservation of the handshake was not released: %v", err)
	}
	r.Cancel()
}

// The same for a session of its own engine (share level CONNECTION): that
// engine belongs to a session id that only this process knows, and the
// gateway that serves next opens the handshake as a session of its own. So
// the engine is terminated instead of being left to idle there (where it
// would count against the user's engine limits).
func TestConnectionEngineOfAHandshakeEndsWithLeadership(t *testing.T) {
	prov := fake.New()
	prov.NeverReady = true
	h := newHarness(t, "engine: {startupTimeout: 5m}\n", prov)
	done := make(chan []byte, 1)
	go func() { done <- h.post(connectMsg("tok?user=alice&share_level=connection"), nil) }()
	var id string
	eventually(t, "the handshake waiting for its engine", func() bool {
		for _, v := range h.engines.List() {
			if v.State == engine.StateStarting && v.Reserved == 1 && v.ShareLevel == string(engine.ShareConnection) {
				id = v.ID
				return true
			}
		}
		return false
	})

	h.cancel() // the leadership ended
	select {
	case body := <-done:
		mustError(t, body, "this gateway is handing over to another gateway or shutting down")
	case <-time.After(20 * time.Second):
		t.Fatal("the handshake still waits after the leadership ended")
	}
	eventually(t, "the session's own engine terminated", func() bool { return prov.Server(id) == nil })
	if got := counter(t, h.met, "quackmux_engines_terminated_total", "reason", "handover"); got != 1 {
		t.Fatalf("engines terminated with reason handover: %v, want 1", got)
	}
}
