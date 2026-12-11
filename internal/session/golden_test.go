package session

import (
	"strings"
	"testing"

	"quackmux/internal/engine"
)

// goldenKey and goldenIDs were minted by quackmux 0.2.0. Clients keep their
// connection ids across gateway replacements, also across versions: a new
// gateway must open the ids of the old one, and (as long as the format does
// not change on purpose) mint the same ones.
const goldenKey = "golden-session-key-of-quackmux-0.2.0"

var goldenIDs = []struct {
	id    string
	route Route
}{
	{"qmAAECAwQFBgcICQoLTZ3kmJmXvgdCgaNoWt2EuiWkMJAFcBMwwGl3w9nU-FXFLz_HJ4znz02xXaWTezWYFPLIIbE9",
		Route{SessionID: "AAECAwQFBgcICQoL", EngineUID: engine.UIDOf("quack-user-alice-x7k2p"),
			BackendConnID: strings.Repeat("AB", 16), User: "alice", CreatedUnix: 1763550000, HeartbeatTimeout: 60}},
	{"qmDA0ODxAREhMUFRYXJ4-d-ts-vxluSsiUg8HgC2wceRKPzPAHXcBzH2TDFI82bwPbd34AEzwJisHbS4VBacDhPm3xFix8yoBjRFcBUQ",
		Route{SessionID: "DA0ODxAREhMUFRYX", EngineUID: engine.UIDOf("quack-connection-1a2b3c"),
			BackendConnID: strings.Repeat("0f", 16), User: "bob@example.com", CreatedUnix: 1765000000, HeartbeatTimeout: 300}},
	{"qmGBkaGxwdHh8gISIjUa_A70aZlI23sIitlH9MtPCsgL-bieTRo4TN_txCymgFWkaDezbWbaZzWQ_KxnYMRnLexrrLErHryqaL69gY0jPCeCTv8gpyDw",
		Route{SessionID: "GBkaGxwdHh8gISIj", EngineUID: engine.UIDOf("static-shared"),
			BackendConnID: "not-hex-but-ok", User: StoredUser(strings.Repeat("u", 50)), CreatedUnix: 1, HeartbeatTimeout: 0xFFFF}},
}

func TestOpensIDsOfEarlierVersions(t *testing.T) {
	s := testSealer(t, goldenKey)
	for _, g := range goldenIDs {
		got, err := s.Open(g.id)
		if err != nil || got != g.route {
			t.Errorf("Open(%s):\n got %+v, %v\nwant %+v", g.id, got, err, g.route)
		}
		if id, err := s.Seal(g.route); err != nil || id != g.id {
			t.Errorf("Seal(%+v) = %s, %v; want the id of 0.2.0 %s", g.route, id, err, g.id)
		}
	}
}

// The engine UIDs in sealed ids are derived from engine names: a change of
// the derivation would route adopted sessions nowhere.
func TestEngineUIDsAreStable(t *testing.T) {
	want := engine.UID{0x70, 0xf5, 0x30, 0x9b, 0x14, 0xcb, 0x65, 0x47}
	if got := engine.UIDOf("quack-user-alice-x7k2p"); got != want {
		t.Fatalf("UIDOf changed: %x, want %x", got, want)
	}
}

func TestKeyRotation(t *testing.T) {
	const oldKey, newKey = goldenKey, "the-new-session-key-0123456789abcdef"
	r := goldenIDs[0].route
	oldID := goldenIDs[0].id

	// Step 1: the new key is accepted, the old one still seals.
	step1, err := NewSealer([]byte(oldKey), []byte(newKey))
	if err != nil {
		t.Fatal(err)
	}
	// Step 2: the new key seals, the old one is still accepted.
	step2, err := NewSealer([]byte(newKey), []byte(oldKey))
	if err != nil {
		t.Fatal(err)
	}
	newID, err := step2.Seal(r)
	if err != nil {
		t.Fatal(err)
	}
	if newID == oldID {
		t.Fatal("the new key minted the old id")
	}
	if id, _ := step1.Seal(r); id != oldID {
		t.Fatalf("step 1 seals with the new key: %s", id)
	}
	// Replicas of both steps open the ids of both keys, so a rollout
	// between the steps ends no session.
	for name, s := range map[string]*Sealer{"step 1": step1, "step 2": step2} {
		for _, id := range []string{oldID, newID} {
			if got, err := s.Open(id); err != nil || got != r {
				t.Errorf("%s: Open(%s) = %+v, %v", name, id, got, err)
			}
		}
	}
	// Step 3: the old key is gone; its ids are foreign now.
	step3 := testSealer(t, newKey)
	if _, err := step3.Open(oldID); err != ErrInvalidID {
		t.Errorf("step 3 opened an id of the dropped key: %v", err)
	}
	if _, err := NewSealer([]byte(newKey), []byte("short")); err == nil || !strings.Contains(err.Error(), "previous session key 1") {
		t.Errorf("a short previous key: %v", err)
	}
}
