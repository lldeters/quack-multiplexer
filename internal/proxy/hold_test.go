package proxy_test

import (
	"bufio"
	"bytes"
	"context"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"quackmux/internal/metrics"
	"quackmux/internal/proxy"
	"quackmux/internal/session"
	"quackmux/internal/upstream"
	"quackmux/internal/wire"
)

// holdGW is a gateway replica that does not serve (or not yet), next to the
// harness's gateway, which serves.
type holdGW struct {
	gw   *proxy.Gateway
	srv  *httptest.Server
	met  *metrics.Metrics
	logs *lockedBuffer
}

type holdOpts struct {
	// sessions is the replica's session manager: the harness's (a former
	// leader that knows the sessions) or nil for a fresh one (a follower).
	sessions *session.Manager
	ready    func() (bool, string)
	peer     func(context.Context) (string, bool)
	hold     time.Duration
	mayHold  func() bool
}

func newHoldGW(t *testing.T, h *harness, o holdOpts) *holdGW {
	t.Helper()
	logs := &lockedBuffer{}
	log := slog.New(slog.NewTextHandler(logs, nil))
	sessions := o.sessions
	if sessions == nil {
		sessions = session.NewManager(h.cfg, h.engines, upstream.New(h.cfg.Server.Upstream), h.sealer, log, nil)
	}
	if o.hold == 0 {
		o.hold = 5 * time.Second
	}
	met := metrics.New()
	gw := proxy.New(proxy.Options{
		Config: h.cfg, Auth: noneAuth{}, Engines: h.engines, Sessions: sessions,
		Upstream: upstream.New(h.cfg.Server.Upstream), Log: log, Metrics: met,
		Ready: o.ready, SessionKey: testKey, Peer: o.peer, HoldTimeout: o.hold, MayHold: o.mayHold,
	})
	srv := httptest.NewServer(gw)
	t.Cleanup(srv.Close)
	return &holdGW{gw: gw, srv: srv, met: met, logs: logs}
}

func (g *holdGW) post(t *testing.T, msg []byte, headers map[string]string) []byte {
	t.Helper()
	req, err := http.NewRequest(http.MethodPost, g.srv.URL+"/quack", bytes.NewReader(msg))
	if err != nil {
		t.Fatal(err)
	}
	for k, v := range headers {
		req.Header.Set(k, v)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("HTTP %d", resp.StatusCode)
	}
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatal(err)
	}
	return body
}

func notServing(why string) func() (bool, string) { return func() (bool, string) { return false, why } }

func noPeer(context.Context) (string, bool) { return "", false }

func prepareMsg(connID, sql string) []byte {
	return wire.PrepareRequest{SQL: sql, QueryUUID: wire.Hugeint{Upper: 7, Lower: 9}}.Encode(wire.Header{ConnectionID: connID})
}

// A follower relays what reaches it to the leader: queries, heartbeats of
// sessions it does not know, and handshakes, whose sessions open on the
// leader. It warns once that the Service should select the leader. A
// request that a peer relayed already is not relayed again (hop limit).
func TestFollowerRelaysToTheLeader(t *testing.T) {
	h := newHarness(t, "", nil)
	connID := h.connect("tok?user=alice", nil)
	f := newHoldGW(t, h, holdOpts{ready: notServing(proxy.ReasonNotLeader), peer: proxy.StaticPeer(h.srv.Listener.Addr().String())})

	mustType(t, f.post(t, prepareMsg(connID, "SELECT 1"), nil), wire.TypePrepareResponse)
	mustType(t, f.post(t, wire.EncodeEmpty(wire.Header{Type: wire.TypeHeartbeatRequest, ConnectionID: connID}), nil),
		wire.TypeSuccessResponse)
	hdr, _, err := wire.DecodeConnectionResponse(f.post(t, connectMsg("tok?user=bob"), nil))
	if err != nil {
		t.Fatalf("relayed handshake: %v", err)
	}
	route, err := h.sealer.Open(hdr.ConnectionID)
	if err != nil {
		t.Fatal(err)
	}
	if v, ok := h.sessions.Get(route.SessionID); !ok || v.User != "bob" {
		t.Fatalf("the relayed handshake opened no session of bob on the leader: %+v", v)
	}
	if got := requestCount(t, f.met, metrics.OutcomeRelayed); got != 3 {
		t.Errorf("requests with outcome relayed: %v, want 3", got)
	}
	if n := strings.Count(f.logs.String(), "it relays them to the leader"); n != 1 {
		t.Errorf("logged the follower warning %d times, want 1:\n%s", n, f.logs)
	}

	// Hop limit: a request with a relay header is refused, not relayed.
	start := time.Now()
	body := f.post(t, prepareMsg(connID, "SELECT 2"), map[string]string{proxy.RelayHeader: "v1;ts=1;addr=x;mac=AAAA"})
	mustError(t, body, "quackmux: gateway is not ready: "+proxy.ReasonNotLeader)
	if d := time.Since(start); d > time.Second {
		t.Errorf("a relayed request was held for %s", d)
	}
}

// A request is held until a replica serves, then relayed there.
func TestHoldWaitsForAReplicaThatServes(t *testing.T) {
	h := newHarness(t, "", nil)
	connID := h.connect("tok?user=alice", nil)
	var serves atomic.Bool
	addr := h.srv.Listener.Addr().String()
	f := newHoldGW(t, h, holdOpts{ready: notServing("handing over to another gateway"), peer: func(context.Context) (string, bool) {
		return addr, serves.Load()
	}})
	time.AfterFunc(300*time.Millisecond, func() { serves.Store(true) })
	start := time.Now()
	mustType(t, f.post(t, prepareMsg(connID, "SELECT 1"), nil), wire.TypePrepareResponse)
	if d := time.Since(start); d < 300*time.Millisecond {
		t.Fatalf("answered after %s, before any replica served", d)
	}
	if got := requestCount(t, f.met, metrics.OutcomeRelayed); got != 1 {
		t.Errorf("requests with outcome relayed: %v, want 1", got)
	}
}

// Without a replica that serves, a held request is refused after the hold
// timeout (it did not run, and the client may send it again); once the
// handover gave up (MayHold false), at once.
func TestHoldTimesOut(t *testing.T) {
	h := newHarness(t, "", nil)
	connID := h.connect("tok?user=alice", nil)
	var gaveUp atomic.Bool
	f := newHoldGW(t, h, holdOpts{ready: notServing("handing over to another gateway"), peer: noPeer,
		hold: 300 * time.Millisecond, mayHold: func() bool { return !gaveUp.Load() }})

	start := time.Now()
	e := mustError(t, f.post(t, prepareMsg(connID, "SELECT 1"), nil),
		"quackmux: gateway is not ready: handing over to another gateway; no gateway served within ha.handoverTimeout")
	if d := time.Since(start); d < 300*time.Millisecond || d > 2*time.Second {
		t.Fatalf("refused after %s, want about the hold timeout", d)
	}
	if e.MustInvalidate || e.ExceptionType != wire.ExceptionConnection {
		t.Fatalf("error %+v: want a retryable connection error", e)
	}
	gaveUp.Store(true)
	start = time.Now()
	mustError(t, f.post(t, connectMsg("tok?user=alice"), nil), "no gateway served within ha.handoverTimeout")
	if d := time.Since(start); d > 200*time.Millisecond {
		t.Fatalf("held for %s after the handover gave up", d)
	}
	if got := requestCount(t, f.met, metrics.OutcomeHeldTimeout); got != 2 {
		t.Errorf("requests with outcome held_timeout: %v, want 2", got)
	}
	// The refused handshake counts as a failed connect, like one that
	// handleConnect refuses because this gateway may no longer start engines.
	if got := counter(t, f.met, "quackmux_connect_failures_total", "reason", "not_ready"); got != 1 {
		t.Errorf("connect failures not_ready: %v, want 1", got)
	}
	// Nothing ran on the engine: the session still works on the leader.
	mustType(t, h.query(connID, "SELECT 1"), wire.TypePrepareResponse)
}

// A leader that hands over answers the heartbeats and the DISCONNECT of its
// own sessions at once (the client's heartbeat thread and its DETACH must
// not wait for the successor), and an id that no key opens with "Invalid
// connection id". It adopts nothing.
func TestHandingOverAnswersItsOwnSessions(t *testing.T) {
	h := newHarness(t, "", nil)
	connID := h.connect("tok?user=alice", nil)
	engineID := h.sessionEngine(connID)
	old := newHoldGW(t, h, holdOpts{sessions: h.sessions, ready: notServing("handing over to another gateway"), peer: noPeer})

	start := time.Now()
	mustType(t, old.post(t, wire.EncodeEmpty(wire.Header{Type: wire.TypeHeartbeatRequest, ConnectionID: connID}), nil),
		wire.TypeSuccessResponse)
	mustError(t, old.post(t, wire.EncodeEmpty(wire.Header{Type: wire.TypeHeartbeatRequest, ConnectionID: "qmforged"}), nil),
		"Invalid connection id")
	mustType(t, old.post(t, wire.EncodeEmpty(wire.Header{Type: wire.TypeDisconnect, ConnectionID: connID}), nil),
		wire.TypeSuccessResponse)
	if d := time.Since(start); d > time.Second {
		t.Fatalf("own sessions waited %s", d)
	}
	if n := h.sessions.Count(); n != 0 {
		t.Fatalf("%d sessions open after the DISCONNECT", n)
	}
	eventually(t, "the DISCONNECT on the engine", func() bool {
		return h.prov.Server(engineID).CountType(wire.TypeDisconnect) == 1
	})
	mustError(t, old.post(t, wire.EncodeEmpty(wire.Header{Type: wire.TypeHeartbeatRequest, ConnectionID: connID}), nil),
		"session closed")
	if got := requestCount(t, old.met, "ok_local"); got != 2 {
		t.Errorf("requests answered locally: %v, want 2", got)
	}
}

// A replica that starts to serve while it holds a request (a follower that
// takes over) serves it itself.
func TestHoldServesHereOnceReady(t *testing.T) {
	h := newHarness(t, "", nil)
	connID := h.connect("tok?user=alice", nil)
	var ready atomic.Bool
	g := newHoldGW(t, h, holdOpts{sessions: h.sessions, peer: noPeer, ready: func() (bool, string) {
		return ready.Load(), "starting up"
	}})
	time.AfterFunc(200*time.Millisecond, func() { ready.Store(true) })
	start := time.Now()
	mustType(t, g.post(t, prepareMsg(connID, "SELECT 1"), nil), wire.TypePrepareResponse)
	if d := time.Since(start); d < 200*time.Millisecond {
		t.Fatalf("served after %s, before the replica was ready", d)
	}
	if got := requestCount(t, g.met, "ok"); got != 1 {
		t.Errorf("requests with outcome ok: %v, want 1", got)
	}
}

// HA-5 with a successor: a handshake that reaches the leader as its
// leadership ends (here: it may no longer start engines) is relayed to the
// gateway that serves now, which opens the session.
func TestHandshakeRelayedWhenTheLeadershipEnds(t *testing.T) {
	old := newHarness(t, "", nil)
	old.engines.SetFence(func() bool { return false })
	next := newHarness(t, "", nil)
	g := newHoldGW(t, old, holdOpts{sessions: old.sessions, ready: func() (bool, string) { return true, "" },
		peer: proxy.StaticPeer(next.srv.Listener.Addr().String())})

	hdr, _, err := wire.DecodeConnectionResponse(g.post(t, connectMsg("tok?user=alice"), nil))
	if err != nil {
		t.Fatalf("handshake: %v", err)
	}
	route, err := next.sealer.Open(hdr.ConnectionID)
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := next.sessions.Get(route.SessionID); !ok {
		t.Fatal("the successor has no session for the relayed handshake")
	}
	if old.prov.Launches() != 0 || len(old.engines.List()) != 0 {
		t.Fatalf("the old leader started an engine: %d launches, %+v", old.prov.Launches(), old.engines.List())
	}
	if got := requestCount(t, g.met, metrics.OutcomeRelayed); got != 1 {
		t.Errorf("requests with outcome relayed: %v, want 1", got)
	}
	if !strings.Contains(g.logs.String(), "handshake relayed to the gateway that serves now") {
		t.Errorf("not logged:\n%s", g.logs)
	}
}

// notServingPeer is a replica that does not serve and finds no other that
// does (a leader that hands over): it answers every relayed request "not
// ready" at once.
func notServingPeer(t *testing.T, h *harness) *holdGW {
	return newHoldGW(t, h, holdOpts{ready: notServing("handing over to another gateway"), peer: noPeer})
}

func (g *holdGW) addr() string { return g.srv.Listener.Addr().String() }

// awaitRefused blocks until g has answered a request "not ready" (it may be
// called outside the test's goroutine).
func (g *holdGW) awaitRefused() {
	for {
		mfs, _ := g.met.Registry.Gather()
		for _, mf := range mfs {
			if mf.GetName() != "quackmux_requests_total" {
				continue
			}
			for _, m := range mf.GetMetric() {
				for _, lp := range m.GetLabel() {
					if lp.GetName() == "outcome" && lp.GetValue() == "not_ready" && m.GetCounter().GetValue() > 0 {
						return
					}
				}
			}
		}
		time.Sleep(5 * time.Millisecond)
	}
}

// A request that is in the relay when this replica begins to serve (its
// peer finder still named the old leader, which answers "not ready") is
// served here, also a handshake and a streamed upload the old leader did not
// read, instead of waiting for the hold timeout.
func TestHeldRequestInTheRelayIsServedHereOnceReady(t *testing.T) {
	for name, tc := range map[string]struct {
		yaml string
		msg  func(h *harness, connID string) []byte
		want wire.MessageType
	}{
		"query": {msg: func(_ *harness, c string) []byte { return prepareMsg(c, "SELECT 1") }, want: wire.TypePrepareResponse},
		"handshake": {msg: func(*harness, string) []byte { return connectMsg("tok?user=bob") },
			want: wire.TypeConnectionResponse},
		"streamed upload": {yaml: "server: {upstream: {maxBufferedRequestBytes: 1024}}\n", want: wire.TypeSendDataResponse,
			msg: func(_ *harness, c string) []byte {
				return append(wire.Header{Type: wire.TypeSendDataRequest, ConnectionID: c}.Encode(), bytes.Repeat([]byte{1}, 64<<10)...)
			}},
	} {
		t.Run(name, func(t *testing.T) {
			h := newHarness(t, tc.yaml, nil)
			connID := h.connect("tok?user=alice", nil)
			old := notServingPeer(t, h)
			var ready atomic.Bool
			f := newHoldGW(t, h, holdOpts{sessions: h.sessions, hold: 10 * time.Second,
				ready: func() (bool, string) { return ready.Load(), proxy.ReasonNotLeader },
				peer:  proxy.StaticPeer(old.addr())}) // a cached answer: the old leader
			go func() {
				old.awaitRefused()
				ready.Store(true) // this replica took over
			}()
			start := time.Now()
			mustType(t, f.post(t, tc.msg(h, connID), nil), tc.want)
			if d := time.Since(start); d > 3*time.Second {
				t.Fatalf("served after %s: the request waited in the relay", d)
			}
			if got := counter(t, f.met, "quackmux_requests_total", "outcome", metrics.OutcomeHeldTimeout); got != 0 {
				t.Fatalf("held_timeout counted %v times", got)
			}
		})
	}
}

// Once the handover gives up (MayHold false), a request that is in the
// relay is refused at once, not at the end of the hold timeout.
func TestHoldInTheRelayEndsWhenTheHandoverGivesUp(t *testing.T) {
	h := newHarness(t, "", nil)
	connID := h.connect("tok?user=alice", nil)
	old := notServingPeer(t, h)
	var gaveUp atomic.Bool
	f := newHoldGW(t, h, holdOpts{ready: notServing("handing over to another gateway"), hold: 10 * time.Second,
		peer: proxy.StaticPeer(old.addr()), mayHold: func() bool { return !gaveUp.Load() }})
	go func() {
		old.awaitRefused()
		gaveUp.Store(true)
	}()
	start := time.Now()
	mustError(t, f.post(t, prepareMsg(connID, "SELECT 1"), nil), "no gateway served within ha.handoverTimeout")
	if d := time.Since(start); d > 3*time.Second {
		t.Fatalf("refused after %s, want soon after the handover gave up", d)
	}
	if got := requestCount(t, f.met, metrics.OutcomeHeldTimeout); got != 1 {
		t.Errorf("requests with outcome held_timeout: %v, want 1", got)
	}
}

// A held request that could not be relayed for another reason than time
// (here the shutdown, AbortQueries) is no held_timeout: it counts as
// relay_failed, and its error says that relaying failed and that it did not
// run.
func TestHeldRequestWhoseRelayFailedIsNoTimeout(t *testing.T) {
	h := newHarness(t, "", nil)
	connID := h.connect("tok?user=alice", nil)
	old := notServingPeer(t, h)
	f := newHoldGW(t, h, holdOpts{ready: notServing("handing over to another gateway"), hold: 10 * time.Second,
		peer: proxy.StaticPeer(old.addr())})
	go func() {
		old.awaitRefused()
		f.gw.AbortQueries()
	}()
	e := mustError(t, f.post(t, prepareMsg(connID, "SELECT 1"), nil),
		"quackmux: gateway is not ready: handing over to another gateway; relaying the request to the gateway that serves failed (")
	if !strings.Contains(e.Message, "the request did not run, try again") || e.ExceptionType != wire.ExceptionConnection {
		t.Fatalf("error %+v", e)
	}
	if got := requestCount(t, f.met, metrics.OutcomeRelayFailed); got != 1 {
		t.Errorf("requests with outcome relay_failed: %v, want 1", got)
	}
	if got := requestCount(t, f.met, metrics.OutcomeHeldTimeout); got != 0 {
		t.Errorf("requests with outcome held_timeout: %v, want 0", got)
	}
	// Nothing ran on the engine: the session still works on the leader.
	mustType(t, h.query(connID, "SELECT 1"), wire.TypePrepareResponse)
}

// A relayed handshake whose engine the receiving gateway may no longer
// provide (its leadership ended: engine.ErrNotLeader) is answered "not
// ready", marked for the relay: the relaying gateway, which holds the whole
// handshake, sends it on to the gateway that serves next, and the session
// opens there. The receiving gateway counts it as not_ready.
func TestRelayedHandshakeGoesOnWhenTheReceiverStopsLeading(t *testing.T) {
	next := newHarness(t, "", nil) // serves next
	stopping := newHarness(t, "", nil)
	stopping.engines.SetFence(func() bool { return false }) // may start no engine
	var stoppingServed atomic.Bool
	stoppingSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		stopping.gw.ServeHTTP(w, r)
		stoppingServed.Store(true)
	}))
	t.Cleanup(stoppingSrv.Close)
	// The relaying gateway first finds the gateway that stops, then the next.
	a := newHoldGW(t, next, holdOpts{ready: notServing("handing over to another gateway"), peer: func(context.Context) (string, bool) {
		if stoppingServed.Load() {
			return next.srv.Listener.Addr().String(), true
		}
		return stoppingSrv.Listener.Addr().String(), true
	}})

	hdr, _, err := wire.DecodeConnectionResponse(a.post(t, connectMsg("tok?user=alice"), nil))
	if err != nil {
		t.Fatalf("handshake: %v", err)
	}
	route, err := next.sealer.Open(hdr.ConnectionID)
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := next.sessions.Get(route.SessionID); !ok {
		t.Fatal("the gateway that serves next has no session for the handshake")
	}
	if got := counter(t, stopping.met, "quackmux_connect_failures_total", "reason", "not_ready"); got != 1 {
		t.Errorf("connect failures not_ready on the stopping gateway: %v, want 1", got)
	}
	if got := requestCount(t, stopping.met, "not_ready"); got != 1 {
		t.Errorf("requests with outcome not_ready on the stopping gateway: %v, want 1", got)
	}
	if got := requestCount(t, a.met, metrics.OutcomeRelayed); got != 1 {
		t.Errorf("requests with outcome relayed: %v, want 1", got)
	}
	if stopping.prov.Launches() != 0 {
		t.Fatal("the stopping gateway started an engine")
	}

	// The answer itself: marked, retryable, and not "could not provide an
	// engine" (which the relay would pass to the client).
	req, err := http.NewRequest(http.MethodPost, stoppingSrv.URL+"/quack", bytes.NewReader(connectMsg("tok?user=alice")))
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set(proxy.RelayHeader, proxy.SignRelayHeader(testKey, time.Now(), http.MethodPost, "/quack", "203.0.113.7:1"))
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	body, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	e := mustError(t, body, "quackmux: gateway is not ready: this gateway may no longer start engines")
	if resp.Header.Get(proxy.NotReadyHeader) != "1" || e.ExceptionType != wire.ExceptionConnection || e.MustInvalidate {
		t.Fatalf("answer %+v with %s %q: want a marked, retryable error", e, proxy.NotReadyHeader, resp.Header.Get(proxy.NotReadyHeader))
	}
}

// While another replica serves, a leader that hands over relays the
// HEARTBEAT and the DISCONNECT of its own sessions there too: the successor
// may have adopted the session (here: the relayed HEARTBEAT makes it), and
// only it can close its copy. After the successor's success the old leader
// closes its own copy without a second DISCONNECT to the engine.
func TestOwnSessionsGoToTheReplicaThatServes(t *testing.T) {
	h := newHarness(t, "", nil)
	connID := h.connect("tok?user=alice", nil)
	engineID := h.sessionEngine(connID)
	succSessions := session.NewManager(h.cfg, h.engines, upstream.New(h.cfg.Server.Upstream), h.sealer,
		slog.New(slog.NewTextHandler(io.Discard, nil)), nil)
	succ := newHoldGW(t, h, holdOpts{sessions: succSessions, ready: func() (bool, string) { return true, "" }})
	old := newHoldGW(t, h, holdOpts{sessions: h.sessions, ready: notServing("handing over to another gateway"),
		peer: proxy.StaticPeer(succ.addr())})

	mustType(t, old.post(t, wire.EncodeEmpty(wire.Header{Type: wire.TypeHeartbeatRequest, ConnectionID: connID}), nil),
		wire.TypeSuccessResponse)
	if n := succSessions.Count(); n != 1 {
		t.Fatalf("the successor has %d sessions after the relayed HEARTBEAT, want the adopted one", n)
	}
	mustType(t, old.post(t, wire.EncodeEmpty(wire.Header{Type: wire.TypeDisconnect, ConnectionID: connID}), nil),
		wire.TypeSuccessResponse)
	if n := succSessions.Count(); n != 0 {
		t.Fatalf("the successor's copy of the session is still open (%d)", n)
	}
	if n := h.sessions.Count(); n != 0 {
		t.Fatalf("the old leader's copy of the session is still open (%d)", n)
	}
	eventually(t, "the DISCONNECT on the engine", func() bool {
		return h.prov.Server(engineID).CountType(wire.TypeDisconnect) == 1
	})
	h.sessions.Wait()
	succSessions.Wait()
	if n := h.prov.Server(engineID).CountType(wire.TypeDisconnect); n != 1 {
		t.Fatalf("the engine got %d DISCONNECTs, want 1", n)
	}
	if got := requestCount(t, old.met, metrics.OutcomeRelayed); got != 2 {
		t.Errorf("requests with outcome relayed: %v, want 2", got)
	}
	if got := requestCount(t, old.met, "ok_local"); got != 0 {
		t.Errorf("requests answered locally: %v, want 0", got)
	}
	if v, ok := h.engines.Get(engineID); !ok || v.Sessions != 0 {
		t.Fatalf("engine %+v (found %v): want no sessions left", v, ok)
	}
}

// If the replica that serves cannot be reached within localAnswerAfter (here
// it answers "not ready"), the HEARTBEAT and the DISCONNECT of an own session
// are answered here after all, well within the 2s that the client's DETACH
// waits.
func TestOwnSessionsAreAnsweredHereIfTheRelayDoesNotGetThrough(t *testing.T) {
	h := newHarness(t, "", nil)
	connID := h.connect("tok?user=alice", nil)
	engineID := h.sessionEngine(connID)
	busy := notServingPeer(t, h)
	old := newHoldGW(t, h, holdOpts{sessions: h.sessions, ready: notServing("handing over to another gateway"),
		peer: proxy.StaticPeer(busy.addr())})

	for _, typ := range []wire.MessageType{wire.TypeHeartbeatRequest, wire.TypeDisconnect} {
		start := time.Now()
		mustType(t, old.post(t, wire.EncodeEmpty(wire.Header{Type: typ, ConnectionID: connID}), nil), wire.TypeSuccessResponse)
		if d := time.Since(start); d > 1800*time.Millisecond {
			t.Fatalf("%s answered after %s", typ, d)
		}
	}
	if requestCount(t, busy.met, "not_ready") == 0 {
		t.Fatal("nothing was relayed")
	}
	if got := requestCount(t, old.met, "ok_local"); got != 2 {
		t.Errorf("requests answered locally: %v, want 2", got)
	}
	if n := h.sessions.Count(); n != 0 {
		t.Fatalf("%d sessions open after the DISCONNECT", n)
	}
	eventually(t, "the DISCONNECT on the engine", func() bool {
		return h.prov.Server(engineID).CountType(wire.TypeDisconnect) == 1
	})
}

// A request that a peer relayed (valid relay header) to a replica that no
// longer leads is a change of leader, no misrouted Service: no warning that
// the Service must select the leader label. A forged header is warned about
// as before.
func TestRelayedRequestAtAFollowerIsNoMisroutedService(t *testing.T) {
	h := newHarness(t, "", nil)
	connID := h.connect("tok?user=alice", nil)
	f := newHoldGW(t, h, holdOpts{ready: notServing(proxy.ReasonNotLeader), peer: noPeer})
	valid := proxy.SignRelayHeader(testKey, time.Now(), http.MethodPost, "/quack", "203.0.113.7:1")
	mustError(t, f.post(t, prepareMsg(connID, "SELECT 1"), map[string]string{proxy.RelayHeader: valid}),
		"quackmux: gateway is not ready: "+proxy.ReasonNotLeader)
	if strings.Contains(f.logs.String(), "does not lead") {
		t.Fatalf("warned about a misrouted Service for a relayed request:\n%s", f.logs)
	}
	if got := requestCount(t, f.met, "not_leader"); got != 1 {
		t.Errorf("requests with outcome not_leader: %v, want 1", got)
	}
	mustError(t, f.post(t, prepareMsg(connID, "SELECT 1"), map[string]string{proxy.RelayHeader: "forged"}),
		"quackmux: gateway is not ready: "+proxy.ReasonNotLeader)
	if n := strings.Count(f.logs.String(), "does not lead"); n != 1 {
		t.Fatalf("logged the follower warning %d times, want 1:\n%s", n, f.logs)
	}
}

// stallingPeer is an address that accepts connections and never answers
// (a peer that hangs, or a proxy that swallows the request).
func stallingPeer(t *testing.T) string {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	var mu sync.Mutex
	var conns []net.Conn
	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			mu.Lock()
			conns = append(conns, c)
			mu.Unlock()
		}
	}()
	t.Cleanup(func() {
		ln.Close()
		mu.Lock()
		defer mu.Unlock()
		for _, c := range conns {
			c.Close()
		}
	})
	return ln.Addr().String()
}

// postWithin is post with a client that gives up after d.
func (g *holdGW) postWithin(t *testing.T, msg []byte, d time.Duration) []byte {
	t.Helper()
	resp, err := (&http.Client{Timeout: d}).Post(g.srv.URL+"/quack", wire.ContentType, bytes.NewReader(msg))
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatal(err)
	}
	return body
}

// localAnswerAfter bounds the whole way to the replica that serves for the
// HEARTBEAT and the DISCONNECT of an own session, not only the start of new
// attempts: a lookup of that replica that hangs (a slow API server behind a
// stale cache), and a peer that takes the request but never answers (the
// relay has no response header timeout), end in the local answer within
// about a second, well within the 2s of the client's DETACH.
func TestOwnSessionsAreAnsweredHereWithinASecond(t *testing.T) {
	for name, peer := range map[string]func(*testing.T) func(context.Context) (string, bool){
		"peer never answers": func(t *testing.T) func(context.Context) (string, bool) { return proxy.StaticPeer(stallingPeer(t)) },
		"lookup hangs": func(*testing.T) func(context.Context) (string, bool) {
			return func(ctx context.Context) (string, bool) { <-ctx.Done(); return "", false }
		},
	} {
		t.Run(name, func(t *testing.T) {
			h := newHarness(t, "", nil)
			connID := h.connect("tok?user=alice", nil)
			engineID := h.sessionEngine(connID)
			old := newHoldGW(t, h, holdOpts{sessions: h.sessions, ready: notServing("handing over to another gateway"),
				hold: 10 * time.Second, peer: peer(t)})

			for _, typ := range []wire.MessageType{wire.TypeHeartbeatRequest, wire.TypeDisconnect} {
				start := time.Now()
				mustType(t, old.postWithin(t, wire.EncodeEmpty(wire.Header{Type: typ, ConnectionID: connID}), 5*time.Second),
					wire.TypeSuccessResponse)
				if d := time.Since(start); d > 1500*time.Millisecond {
					t.Fatalf("%s answered after %s", typ, d)
				}
			}
			if got := requestCount(t, old.met, "ok_local"); got != 2 {
				t.Errorf("requests answered locally: %v, want 2", got)
			}
			if n := h.sessions.Count(); n != 0 {
				t.Fatalf("%d sessions open after the DISCONNECT", n)
			}
			eventually(t, "the DISCONNECT on the engine", func() bool {
				return h.prov.Server(engineID).CountType(wire.TypeDisconnect) == 1
			})
		})
	}
}

// A DISCONNECT of an own session while the query time limit may still have
// to cancel a query of it (a PREPARE that the old leader forwards, whose
// client waits or went away) is answered here although a successor serves:
// relayed, the successor, which does not know the query, would send the
// engine the DISCONNECT at once, and the query would run past its limit
// (the engine lets it finish, and a CANCEL no longer reaches it). Here the
// DISCONNECT to the engine waits until the limit cancelled the query by its
// uuid, which a gateway that drains after its handover still does.
func TestOwnDisconnectWaitsForTheQueryLimitDuringAHandover(t *testing.T) {
	for _, left := range []bool{false, true} {
		t.Run(fmt.Sprintf("client left=%v", left), func(t *testing.T) {
			h := newHarness(t, "limits: {queryTimeout: 500ms}\n", nil)
			c := h.connect("tok?user=alice", nil)
			srv := h.prov.Server(h.sessionEngine(c))
			succSessions := session.NewManager(h.cfg, h.engines, upstream.New(h.cfg.Server.Upstream), h.sealer,
				slog.New(slog.NewTextHandler(io.Discard, nil)), nil)
			succ := newHoldGW(t, h, holdOpts{sessions: succSessions, ready: func() (bool, string) { return true, "" }})
			// The handover is one step: the old leader stops serving, no longer
			// holds a fresh lease, and drains. The fences are set before any
			// request, not while the clock of a query runs.
			var leading atomic.Bool
			leading.Store(true)
			old := newHoldGW(t, h, holdOpts{sessions: h.sessions, peer: proxy.StaticPeer(succ.addr()),
				ready: func() (bool, string) { return leading.Load(), "handing over to another gateway" }})
			proxy.SetFence(old.gw, leading.Load)
			proxy.SetDrainFence(old.gw, func() bool { return !leading.Load() })

			msg := wire.PrepareRequest{SQL: "SLEEP 5000", QueryUUID: uuidA}.Encode(wire.Header{ConnectionID: c, ClientQueryID: wire.SomeIdx(5)})
			answer := make(chan []byte, 1)
			if left {
				postAndLeave(t, old.srv.URL, msg)
			} else {
				go func() { answer <- old.post(t, msg, nil) }()
			}
			// Not InFlight: a request counts there from its arrival, before
			// the gateway asks whether it serves. The handover once began at
			// that point, and the DISCONNECT overtook the PREPARE, which then
			// never reached the engine (it was held and relayed, or found its
			// session closed). At the engine, the PREPARE is past the old
			// leader's readiness check (served there, not relayed), and the
			// limit follows it.
			eventually(t, "the PREPARE at the engine", func() bool { return srv.Handling(wire.TypePrepareRequest) == 1 })

			// The handover: the successor serves, and the old leader drains.
			leading.Store(false)
			start := time.Now()
			mustType(t, old.post(t, wire.EncodeEmpty(wire.Header{Type: wire.TypeDisconnect, ConnectionID: c}), nil),
				wire.TypeSuccessResponse)
			if d := time.Since(start); d > time.Second {
				t.Fatalf("the DISCONNECT was answered after %s", d)
			}

			if !left {
				mustTimeout(t, wait(t, "the PREPARE", answer), "500ms", "limits.queryTimeout")
			}
			waitCancels(t, srv, uuidA)
			disconnectedAfterCancel(t, srv)
			if got := requestCount(t, old.met, "ok_local"); got != 1 {
				t.Errorf("DISCONNECTs answered locally: %v, want 1", got)
			}
			if got := requestsOfType(t, succ.met, wire.TypeDisconnect); got != 0 {
				t.Errorf("the successor got %v DISCONNECTs, want none", got)
			}
			if n := h.sessions.Count(); n != 0 {
				t.Fatalf("the old leader's copy of the session is still open (%d)", n)
			}
		})
	}
}

// postInParts sends msg to the gateway at url in a POST with a
// Content-Length, of which it writes only the first n bytes: the gateway
// has the request but not all of its message. send writes the rest, and the
// answer arrives on the channel it returns.
func postInParts(t *testing.T, url string, msg []byte, n int) (send func() <-chan []byte) {
	t.Helper()
	addr := strings.TrimPrefix(url, "http://")
	conn, err := net.Dial("tcp", addr)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { conn.Close() })
	var b bytes.Buffer
	fmt.Fprintf(&b, "POST /quack HTTP/1.1\r\nHost: %s\r\nContent-Type: %s\r\nContent-Length: %d\r\n\r\n",
		addr, wire.ContentType, len(msg))
	b.Write(msg[:n])
	if _, err := conn.Write(b.Bytes()); err != nil {
		t.Fatal(err)
	}
	return func() <-chan []byte {
		t.Helper()
		if _, err := conn.Write(msg[n:]); err != nil {
			t.Fatal(err)
		}
		answer := make(chan []byte, 1)
		go func() {
			// No answer (nil) fails where the test looks at it: this goroutine
			// may outlive the test.
			var body []byte
			if resp, err := http.ReadResponse(bufio.NewReader(conn), nil); err == nil {
				body, _ = io.ReadAll(resp.Body)
				resp.Body.Close()
			}
			answer <- body
		}()
		return answer
	}
}

// A DISCONNECT of an own session that the old leader relays to its
// successor (no query of the session waits for the engine) reaches the
// engine from there at once. A request of the session that the old leader
// admitted while it still served, and whose message arrives while the
// DISCONNECT is on its way, is not forwarded: it waits for the DISCONNECT
// and finds its session closed. The old leader once followed and forwarded
// it, the engine got it before the successor's DISCONNECT and ran it on,
// and the copy of the session here closed without waiting for the query
// time limit: nothing cancelled the query.
func TestRequestsWaitForADisconnectRelayedDuringAHandover(t *testing.T) {
	for _, typ := range []wire.MessageType{wire.TypePrepareRequest, wire.TypeFetchRequest} {
		t.Run(typ.String(), func(t *testing.T) {
			h := newHarness(t, "limits: {queryTimeout: 1m}\n", nil)
			c := h.connect("tok?user=alice", nil)
			srv := h.prov.Server(h.sessionEngine(c))
			succSessions := session.NewManager(h.cfg, h.engines, upstream.New(h.cfg.Server.Upstream), h.sealer,
				slog.New(slog.NewTextHandler(io.Discard, nil)), nil)
			succ := newHoldGW(t, h, holdOpts{sessions: succSessions, ready: func() (bool, string) { return true, "" }})
			// The successor takes a relayed request only once the test lets it.
			arrived, unblock := make(chan struct{}, 1), make(chan struct{})
			release := sync.OnceFunc(func() { close(unblock) })
			blocking := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if proxy.IsRelayed(r) {
					select {
					case arrived <- struct{}{}:
					default:
					}
					<-unblock
				}
				succ.gw.ServeHTTP(w, r)
			}))
			t.Cleanup(blocking.Close)
			var leading atomic.Bool
			var asked atomic.Int64 // how often the old leader asked whether it serves
			leading.Store(true)
			old := newHoldGW(t, h, holdOpts{sessions: h.sessions, peer: proxy.StaticPeer(blocking.Listener.Addr().String()),
				ready: func() (bool, string) {
					ok := leading.Load()
					asked.Add(1)
					return ok, "handing over to another gateway"
				}})
			proxy.SetFence(old.gw, leading.Load)
			proxy.SetDrainFence(old.gw, func() bool { return !leading.Load() })
			t.Cleanup(release) // before the servers close

			msg := wire.PrepareRequest{SQL: "SLEEP 5000", QueryUUID: uuidA}.Encode(wire.Header{ConnectionID: c})
			if typ == wire.TypeFetchRequest {
				// A query that the old leader follows, with no request of it
				// in flight.
				mustType(t, old.post(t, wire.PrepareRequest{SQL: "STREAM 2 1000", QueryUUID: uuidA}.Encode(wire.Header{ConnectionID: c}), nil),
					wire.TypePrepareResponse)
				msg = wire.FetchRequest{QueryUUID: uuidA, BatchIndex: 1}.Encode(wire.Header{ConnectionID: c})
			}
			// The request reaches the old leader while it serves; the last
			// byte of its message is still missing.
			before := asked.Load()
			send := postInParts(t, old.srv.URL, msg, len(msg)-1)
			eventually(t, "the request admitted", func() bool { return asked.Load() > before })

			// The handover, and the client's DISCONNECT, which the old leader
			// relays to the successor.
			leading.Store(false)
			disconnected := make(chan []byte, 1)
			go func() {
				disconnected <- old.post(t, wire.EncodeEmpty(wire.Header{Type: wire.TypeDisconnect, ConnectionID: c}), nil)
			}()
			select {
			case <-arrived:
			case <-time.After(5 * time.Second):
				t.Fatal("the old leader did not relay the DISCONNECT")
			}
			// The rest of the message arrives while the DISCONNECT is on its
			// way, and the old leader gets time to forward the request (it once
			// did).
			answer := send()
			time.Sleep(200 * time.Millisecond)
			release()

			mustType(t, wait(t, "the DISCONNECT", disconnected), wire.TypeSuccessResponse)
			mustError(t, wait(t, "the "+typ.String(), answer), "session closed: client disconnect")
			eventually(t, "the DISCONNECT at the engine", func() bool { return srv.CountType(wire.TypeDisconnect) > 0 })
			if n := srv.CountType(typ); n != 0 {
				t.Fatalf("the engine got the %s although its DISCONNECT went to the successor first", typ)
			}
			if got := requestCount(t, old.met, "session_closed"); got != 1 {
				t.Errorf("requests answered with the closed session: %v, want 1", got)
			}
			if _, q := proxy.TrackedQueries(old.gw); q != 0 {
				t.Errorf("the old leader still follows %d queries of the closed session", q)
			}
		})
	}
}
