package proxy_test

import (
	"strings"
	"testing"

	"quackmux/internal/engine"
	"quackmux/internal/metrics"
	"quackmux/internal/wire"
)

// connectMsgFrom is connectMsg with another client_id.
func connectMsgFrom(token, clientID string) []byte {
	return wire.ConnectionRequest{
		AuthString: token, ClientDuckDBVersion: "v2.0.0", ClientPlatform: "test_platform",
		MinSupportedVersion: 3, MaxSupportedVersion: 3, ClientID: clientID, HeartbeatTimeoutSeconds: 60,
	}.Encode(wire.Header{})
}

// counter reads a counter of the registry with one label.
func counter(t *testing.T, m *metrics.Metrics, name, label, value string) float64 {
	t.Helper()
	families, err := m.Registry.Gather()
	if err != nil {
		t.Fatal(err)
	}
	for _, f := range families {
		if f.GetName() != name {
			continue
		}
		for _, mm := range f.GetMetric() {
			for _, l := range mm.GetLabel() {
				if l.GetName() == label && l.GetValue() == value {
					return mm.GetCounter().GetValue()
				}
			}
		}
	}
	return 0
}

// A session that makes its engine attach the gateway connects with the
// engine's client_id: the gateway refuses it before authentication, starts
// no engine and opens no session.
func TestConnectionsFromEnginesAreRefused(t *testing.T) {
	h := newHarness(t, "", nil)
	long := strings.Repeat("x", 500)
	// The cut falls into a two-byte character, which is dropped whole.
	accents := strings.Repeat("x", 127) + strings.Repeat("é", 10)
	for _, tc := range []struct{ clientID, engineID string }{
		{engine.ClientID("quack-user-alice-x7k2p"), "quack-user-alice-x7k2p"},
		{engine.ClientIDPrefix, ""},
		{engine.ClientID(long), long[:128] + "…"},
		{engine.ClientID(accents), accents[:127] + "…"},
	} {
		// A token that fails authentication: the refusal comes first.
		body := h.post(connectMsgFrom("bad?user=alice", tc.clientID), nil)
		e := mustError(t, body, "quackmux: connections from quackmux engines are refused")
		if !strings.Contains(e.Message, `engine "`+tc.engineID+`"`) {
			t.Errorf("message %q does not name engine %q", e.Message, tc.engineID)
		}
		if e.ExceptionType != wire.ExceptionPermission {
			t.Errorf("exception type %q, want %q", e.ExceptionType, wire.ExceptionPermission)
		}
	}
	if n := h.prov.Launches(); n != 0 {
		t.Fatalf("%d engines launched for refused connections", n)
	}
	if n := h.sessions.Count(); n != 0 {
		t.Fatalf("%d sessions open after refused connections", n)
	}
	if got := counter(t, h.met, "quackmux_connect_failures_total", "reason", "loop"); got != 4 {
		t.Fatalf("connect failures with reason loop: %v, want 4", got)
	}
	if got := counter(t, h.met, "quackmux_auth_failures_total", "method", "none"); got != 0 {
		t.Fatalf("authentication failures: %v, want 0 (refused before authentication)", got)
	}

	// The same token without the engine's client_id fails authentication.
	mustError(t, h.post(connectMsgFrom("bad?user=alice", "client-1234"), nil), "Authentication failed")
	if got := counter(t, h.met, "quackmux_auth_failures_total", "method", "none"); got != 1 {
		t.Fatalf("authentication failures: %v, want 1", got)
	}

	// Other client ids connect, also ones that merely contain the prefix.
	for _, id := range []string{"client-1234", "x" + engine.ClientIDPrefix + "e1", "QUACKMUX-ENGINE:e1"} {
		mustType(t, h.post(connectMsgFrom("tok?user=alice", id), nil), wire.TypeConnectionResponse)
	}
}
