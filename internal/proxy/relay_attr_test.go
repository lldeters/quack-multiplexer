package proxy_test

import (
	"bytes"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"quackmux/internal/metrics"
	"quackmux/internal/proxy"
	"quackmux/internal/upstream"
	"quackmux/internal/wire"
)

// A handshake that a peer gateway relayed with a valid X-Quackmux-Relay
// header opens a session of the client the header names, not of the peer:
// session records, the admin API and logs show the real client. A forged,
// stale or foreign header is ignored (with a warning): the session then
// shows the address the request came from.
func TestRelayedHandshakeKeepsClientAddress(t *testing.T) {
	h := newHarness(t, "", nil)
	logs := &lockedBuffer{}
	gw := proxy.New(proxy.Options{
		Config: h.cfg, Auth: noneAuth{}, Engines: h.engines, Sessions: h.sessions,
		Upstream: upstream.New(h.cfg.Server.Upstream), Log: slog.New(slog.NewTextHandler(logs, nil)), Metrics: metrics.New(),
		SessionKey: testKey,
	})
	gw.SetClock(h.clock.Now)
	srv := httptest.NewServer(gw)
	defer srv.Close()

	const client = "203.0.113.7:51234"
	now := h.clock.Now()
	for _, tc := range []struct {
		name, header string
		relayed      bool
	}{
		{"valid", proxy.SignRelayHeader(testKey, now, http.MethodPost, "/quack", client), true},
		{"other key", proxy.SignRelayHeader([]byte("another session key, 16+ bytes"), now, http.MethodPost, "/quack", client), false},
		{"stale", proxy.SignRelayHeader(testKey, now.Add(-2*time.Minute), http.MethodPost, "/quack", client), false},
		{"forged", "v1;ts=1;addr=203.0.113.7%3A51234;mac=AAAA", false},
		{"none", "", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			req, err := http.NewRequest(http.MethodPost, srv.URL+"/quack", bytes.NewReader(connectMsg("tok?user=alice")))
			if err != nil {
				t.Fatal(err)
			}
			if tc.header != "" {
				req.Header.Set(proxy.RelayHeader, tc.header)
			}
			resp, err := http.DefaultClient.Do(req)
			if err != nil {
				t.Fatal(err)
			}
			body, err := io.ReadAll(resp.Body)
			resp.Body.Close()
			if err != nil {
				t.Fatal(err)
			}
			hdr, _, err := wire.DecodeConnectionResponse(body)
			if err != nil {
				t.Fatalf("handshake failed: %v", err)
			}
			route, err := h.sealer.Open(hdr.ConnectionID)
			if err != nil {
				t.Fatal(err)
			}
			v, ok := h.sessions.Get(route.SessionID)
			if !ok {
				t.Fatal("no session")
			}
			if got := v.RemoteAddr == client; got != tc.relayed {
				t.Fatalf("session RemoteAddr %q (relayed: %v)", v.RemoteAddr, tc.relayed)
			}
			if !tc.relayed && !strings.HasPrefix(v.RemoteAddr, "127.0.0.1:") {
				t.Fatalf("session RemoteAddr %q, want the address the request came from", v.RemoteAddr)
			}
		})
	}
	if n := strings.Count(logs.String(), "ignoring an invalid"); n != 1 {
		t.Fatalf("%d warnings about invalid relay headers, want 1 (rate-limited):\n%s", n, logs)
	}
}
