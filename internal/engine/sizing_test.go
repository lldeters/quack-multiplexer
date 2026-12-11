package engine_test

import (
	"context"
	"strings"
	"testing"

	corev1 "k8s.io/api/core/v1"

	"quackmux/internal/engine"
	"quackmux/internal/engine/fake"
)

const sizedConfig = `
defaults: {profile: s}
profiles:
  s:
    settings: {memory_limit: 3GB, threads: "2"}
    resources:
      requests: {cpu: "1", memory: 4Gi}
      limits: {memory: 4Gi}
    sizing: {memory: {max: 16Gi}, cpu: {max: "4"}}
    maxEnginesPerUser: 2
    warmPool: {size: 1}
`

func TestSizedEngines(t *testing.T) {
	prov := fake.New()
	m, _ := newManager(t, sizedConfig, prov)
	ctx := context.Background()
	user := func(owner, size string) engine.Key {
		return engine.Key{ShareLevel: engine.ShareUser, Owner: owner, Subdomain: "default", Profile: "s", Size: size}
	}

	plain, err := m.Acquire(ctx, user("alice", ""), "alice")
	if err != nil {
		t.Fatal(err)
	}
	plain.Commit()
	big, err := m.Acquire(ctx, user("alice", "memory=8Gi"), "alice")
	if err != nil {
		t.Fatal(err)
	}
	big.Commit()
	if big.ID == plain.ID {
		t.Fatal("a size must get an engine of its own")
	}

	// The engine of the size runs the scaled profile.
	req, ok := prov.Request(big.ID)
	if !ok {
		t.Fatal("no launch request")
	}
	if req.ProfileName != "s" || req.Key.Size != "memory=8Gi" {
		t.Errorf("launch request %q %+v", req.ProfileName, req.Key)
	}
	if q := req.Profile.Resources.Limits[corev1.ResourceMemory]; q.String() != "8Gi" {
		t.Errorf("memory limit %s, want 8Gi", q.String())
	}
	if req.Profile.Settings["memory_limit"] != "5723MiB" || req.Profile.Sizing != nil {
		t.Errorf("sized profile: settings %v, sizing %+v", req.Profile.Settings, req.Profile.Sizing)
	}
	if req, _ := prov.Request(plain.ID); req.Profile.Settings["memory_limit"] != "3GB" {
		t.Errorf("unsized engine: settings %v", req.Profile.Settings)
	}

	// The same size shares the engine.
	launches := prov.Launches()
	again, err := m.Acquire(ctx, user("alice", "memory=8Gi"), "alice")
	if err != nil {
		t.Fatal(err)
	}
	again.Release()
	if again.ID != big.ID || prov.Launches() != launches {
		t.Fatalf("same size: engine %s (want %s), %d launches (want %d)", again.ID, big.ID, prov.Launches(), launches)
	}

	// Views show the size, and the engines' specs are current.
	waitFor(t, "both engines ready", func() bool {
		n := 0
		for _, v := range m.List() {
			if (v.ID == plain.ID || v.ID == big.ID) && v.State == engine.StateReady {
				n++
			}
		}
		return n == 2
	})
	for _, v := range m.List() {
		switch v.ID {
		case plain.ID:
			if v.Size != "" || !v.SpecCurrent || v.Key != "USER/alice/default/s#0" {
				t.Errorf("plain view %+v", v)
			}
		case big.ID:
			if v.Size != "memory=8Gi" || !v.SpecCurrent || v.Key != "USER/alice/default/s;memory=8Gi#0" {
				t.Errorf("sized view %+v", v)
			}
		}
	}

	// The profile's limits count engines of every size.
	_, err = m.Acquire(ctx, user("alice", "cpu=2"), "alice")
	wantProfileLimit(t, err, "s", "maxEnginesPerUser")
	if err != nil && strings.Contains(err.Error(), "of this size") {
		t.Errorf("misleading message %q", err)
	}
}

func TestSizedConnectionSkipsWarmPool(t *testing.T) {
	prov := fake.New()
	m, _ := newManager(t, sizedConfig, prov)
	ctx := context.Background()
	warm := func() []string {
		var ids []string
		for _, v := range m.List() {
			if v.Warm && v.State == engine.StateReady {
				ids = append(ids, v.ID)
			}
		}
		return ids
	}
	m.Reconcile()
	waitFor(t, "a warm engine", func() bool { return len(warm()) == 1 })
	warmID := warm()[0]

	conn := func(owner, size string) engine.Key {
		return engine.Key{ShareLevel: engine.ShareConnection, Owner: owner, Profile: "s", Size: size}
	}
	sized, err := m.Acquire(ctx, conn("sess-1", "cpu=2"), "bob")
	if err != nil {
		t.Fatal(err)
	}
	sized.Commit()
	if sized.ID == warmID {
		t.Fatal("a session with its own size must not get a warm engine of the profile's size")
	}
	if got := warm(); len(got) != 1 || got[0] != warmID {
		t.Fatalf("warm engines %v, want %s untouched", got, warmID)
	}
	if req, _ := prov.Request(sized.ID); req.Profile.Settings["threads"] != "4" {
		t.Errorf("sized engine settings %v", req.Profile.Settings)
	}
	plain, err := m.Acquire(ctx, conn("sess-2", ""), "carol")
	if err != nil {
		t.Fatal(err)
	}
	plain.Commit()
	if plain.ID != warmID {
		t.Fatalf("a session of the profile's size gets the warm engine, got %s", plain.ID)
	}
}

func TestEngineOfDisallowedSizeIsOutdated(t *testing.T) {
	prov := fake.New()
	// Found at start-up: an engine of a size the profile no longer allows
	// (its maximum was lowered), and one of an allowed size.
	tooBig := engine.Key{ShareLevel: engine.ShareUser, Owner: "alice", Subdomain: "default", Profile: "s", Size: "memory=32Gi"}
	fine := engine.Key{ShareLevel: engine.ShareUser, Owner: "bob", Subdomain: "default", Profile: "s", Size: "memory=8Gi"}
	prov.AddReady("old-big", tooBig, "t1")
	prov.AddReady("old-fine", fine, "t2")
	m, _ := newManager(t, sizedConfig, prov)
	waitFor(t, "recovered engines", func() bool { return len(m.List()) >= 2 })
	for _, v := range m.List() {
		switch v.ID {
		case "old-big":
			if v.SpecCurrent || v.Size != "memory=32Gi" {
				t.Errorf("engine of a disallowed size: %+v", v)
			}
		case "old-fine":
			if !v.SpecCurrent || v.Size != "memory=8Gi" {
				t.Errorf("engine of an allowed size: %+v", v)
			}
		}
	}
	// A session of the disallowed size cannot reach it: its key is gone
	// from the policy, and Acquire of such a key fails.
	if _, err := m.Acquire(context.Background(), tooBig, "alice"); err == nil {
		t.Error("Acquire of a disallowed size succeeded")
	}
}
