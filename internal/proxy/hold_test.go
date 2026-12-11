package proxy_test

import (
	"bytes"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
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
	peer     func() (string, bool)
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

func noPeer() (string, bool) { return "", false }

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
	f := newHoldGW(t, h, holdOpts{ready: notServing("handing over to another gateway"), peer: func() (string, bool) {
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
