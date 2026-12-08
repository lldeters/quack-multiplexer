package session

import (
	"slices"
	"strings"
	"testing"

	"quackmux/internal/engine"
)

// resettingEngines knows engine e1 by its UID; AttachAdopted fails with err.
type resettingEngines struct {
	adoptEngines
	err error
}

func (e resettingEngines) AttachAdopted(string, string, string) error { return e.err }

// sealFor seals a route to engine e1 for alice.
func sealFor(t *testing.T, m *Manager, conn string) string {
	t.Helper()
	id, err := m.sealer.Seal(Route{SessionID: NewSessionID(), EngineUID: engine.UIDOf("e1"),
		BackendConnID: strings.Repeat(conn, 32), User: "alice", CreatedUnix: m.now().Unix(), HeartbeatTimeout: 60})
	if err != nil {
		t.Fatal(err)
	}
	return id
}

// While its engine is being reset, a session is not adopted, but the
// client may try again: its connection on the engine stays.
func TestAdoptionWhileTheEngineIsReset(t *testing.T) {
	b := &recordingBackend{}
	m, _ := newTestManager(t, resettingEngines{err: engine.ErrEngineResetting}, b)
	id := sealFor(t, m, "A")
	s, c, err := m.Resolve(id)
	if err != nil || s != nil || c == nil || !c.Transient || c.MustInvalidate ||
		!strings.Contains(c.Reason, "is being reset, try again shortly") {
		t.Fatalf("Resolve = %v, %+v, %v; want a transient refusal", s, c, err)
	}
	m.Wait()
	if got := b.messages(); slices.Contains(got, "DISCONNECT") {
		t.Fatalf("messages to the engine %q, want no DISCONNECT", got)
	}
	if n := m.Count(); n != 0 {
		t.Fatalf("%d sessions open, want none", n)
	}
}

// A session whose engine a reset changed after it was opened is not
// adopted: it is closed for good, also for later requests, and its
// connection on the engine is closed.
func TestSessionOfAResetEngineIsNotAdopted(t *testing.T) {
	b := &recordingBackend{}
	m, _ := newTestManager(t, resettingEngines{err: engine.ErrEngineWasReset}, b)
	id := sealFor(t, m, "A")
	s, c, err := m.Resolve(id)
	if err != nil || s != nil || c == nil || c.Transient || !c.MustInvalidate ||
		c.Reason != engine.ErrEngineWasReset.Error() {
		t.Fatalf("Resolve = %v, %+v, %v; want the session closed for good", s, c, err)
	}
	m.Wait()
	if got := b.messages(); !slices.Equal(got, []string{"HEARTBEAT", "DISCONNECT"}) {
		t.Fatalf("messages to the engine %q, want the confirming HEARTBEAT and a DISCONNECT", got)
	}
	if n := m.Count(); n != 0 {
		t.Fatalf("%d sessions open, want none", n)
	}
	// The tombstone answers the next request without asking the engine.
	s, c2, err := m.Resolve(id)
	if err != nil || s != nil || c2 == nil || c2.Reason != c.Reason {
		t.Fatalf("second Resolve = %v, %+v, %v; want the same refusal", s, c2, err)
	}
	if got := b.messages(); len(got) != 2 {
		t.Fatalf("messages to the engine %q after the second request, want no new ones", got)
	}
}
