package session

import (
	"context"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"quackmux/internal/upstream"
	"quackmux/internal/wire"
)

// revokeAll revokes every session.
type revokeAll struct{}

func (revokeAll) Revoked(string, string, string, time.Time) string { return "user removed" }

// goneBackend answers every HEARTBEAT like an engine that no longer knows the
// connection.
type goneBackend struct{ recordingBackend }

func (b *goneBackend) Heartbeat(ctx context.Context, endpoint, conn string) error {
	_ = b.add("HEARTBEAT")
	return &upstream.EngineError{Response: wire.ErrorResponse{Message: upstream.MsgInvalidConnection}}
}

// fencedManager returns a manager on a clock of its own whose fence reports
// false once stopping is set, as without leader election at shutdown.
func fencedManager(t *testing.T, b Backend) (m *Manager, open func() *Session, stopping *atomic.Bool, advance func(time.Duration)) {
	t.Helper()
	m, open = newTestManager(t, liveEngines{}, b)
	var mu sync.Mutex
	now := time.Now()
	m.SetClock(func() time.Time { mu.Lock(); defer mu.Unlock(); return now })
	advance = func(d time.Duration) { mu.Lock(); now = now.Add(d); mu.Unlock() }
	stopping = &atomic.Bool{}
	m.SetFence(func() bool { return !stopping.Load() })
	return m, open, stopping, advance
}

// While the fence reports false (a gateway without leader election that
// shuts down, while its replacement may serve the sessions), Reap makes no
// closing decision: no heartbeat lease, idle timeout, maximum lifetime or
// revocation closes a session, nothing is cancelled or disconnected on the
// engine, and no tombstone expires. It only keeps the engine leases of the
// sessions with requests in flight alive, for as long as the drain takes.
func TestFencedReapOnlyKeepsInFlightSessionsAlive(t *testing.T) {
	b := &recordingBackend{}
	m, open, stopping, advance := fencedManager(t, b)
	m.cfg.Session.IdleTimeout.Duration = time.Minute
	m.cfg.Session.MaxLifetime.Duration = 30 * time.Minute
	m.SetRevoker(revokeAll{})
	busy, idle := open(), open()
	r, err := m.Reserve("alice", 0)
	if err != nil {
		t.Fatal(err)
	}
	closed, closedID, err := r.Open(OpenParams{SessionID: NewSessionID(), User: "alice", EngineID: "e1",
		BackendConnID: strings.Repeat("B", 32), HeartbeatTimeout: time.Minute})
	if err != nil {
		t.Fatal(err)
	}
	m.Close(closed.ID, "client disconnect", CloseMode{Force: true})
	if _, ok := busy.Begin(m.now(), wire.TypePrepareRequest); !ok {
		t.Fatal("Begin failed")
	}

	stopping.Store(true)
	// Two hours of drain: every timeout passed, and the engine lease (1h)
	// needs renewing several times.
	every := m.cfg.Session.BackendHeartbeatTimeout.Duration/3 + time.Second
	var rounds int
	for elapsed := time.Duration(0); elapsed < 2*time.Hour; elapsed += every {
		advance(every)
		m.Reap()
		m.Wait()
		rounds++
	}
	sent := b.messages()
	if slices.Contains(sent, "DISCONNECT") || slices.Contains(sent, "CANCEL") {
		t.Fatalf("the fenced manager sent %v", sent)
	}
	if n := len(sent); n != rounds {
		t.Fatalf("%d keep-alives in %d rounds (%v), want one per round for the session in flight", n, rounds, sent)
	}
	for _, s := range []*Session{busy, idle} {
		if _, gone := s.Closed(); gone || m.Count() != 2 {
			t.Fatalf("the fenced manager closed a session (%d open)", m.Count())
		}
	}
	if _, c, err := m.Resolve(closedID); err != nil || c == nil || c.Reason != "client disconnect" {
		t.Fatalf("the tombstone of a closed session: %+v, %v; want it kept while fenced", c, err)
	}

	// Without the fence the same Reap closes them all.
	stopping.Store(false)
	busy.End(m.now(), wire.TypePrepareRequest)
	m.Reap()
	m.Wait()
	if m.Count() != 0 {
		t.Fatalf("%d sessions open after an unfenced Reap, want 0", m.Count())
	}
}

// A session whose connection the engine reports gone at a keep-alive ends
// here as well while the fence reports false, but without the DISCONNECT
// that ClosedByBackend otherwise sends as a precaution.
func TestFencedKeepAliveOfGoneConnection(t *testing.T) {
	b := &goneBackend{}
	m, open, stopping, advance := fencedManager(t, b)
	s := open()
	if _, ok := s.Begin(m.now(), wire.TypeFetchRequest); !ok {
		t.Fatal("Begin failed")
	}
	stopping.Store(true)
	advance(m.cfg.Session.BackendHeartbeatTimeout.Duration/3 + time.Second)
	m.Reap()
	m.Wait()
	c, gone := s.Closed()
	if !gone || c.Reason != "backend closed the connection: "+upstream.MsgInvalidConnection {
		t.Fatalf("session after its engine reported the connection gone: %+v (closed %v)", c, gone)
	}
	if sent := b.messages(); !slices.Equal(sent, []string{"HEARTBEAT"}) {
		t.Fatalf("sent %v, want only the keep-alive", sent)
	}

	// With the fence true the DISCONNECT goes out as before.
	stopping.Store(false)
	m.ClosedByBackend(open(), upstream.MsgInvalidConnection)
	m.Wait()
	if sent := b.messages(); !slices.Equal(sent, []string{"HEARTBEAT", "DISCONNECT"}) {
		t.Fatalf("sent %v, want the DISCONNECT of the unfenced close", sent)
	}
}
