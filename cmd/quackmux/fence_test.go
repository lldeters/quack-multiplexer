package main

import (
	"sync/atomic"
	"testing"
)

// Without leader election the background work is fenced once the shutdown
// begins (NHA-4). With it the fence is the freshness of the lease, whether
// the process is stopping or not: the lease release at the handover ends it.
func TestBackgroundFence(t *testing.T) {
	var stopping atomic.Bool
	fence := backgroundFence(nil, &stopping)
	if !fence() {
		t.Fatal("without HA the fence reports false before the shutdown")
	}
	stopping.Store(true)
	if fence() {
		t.Fatal("without HA the fence reports true during the shutdown")
	}

	var fresh atomic.Bool
	fresh.Store(true)
	fence = backgroundFence(fresh.Load, &stopping)
	if !fence() {
		t.Fatal("with HA the fence reports false while the lease is fresh")
	}
	fresh.Store(false)
	if fence() {
		t.Fatal("with HA the fence reports true while the lease is not fresh")
	}
}
