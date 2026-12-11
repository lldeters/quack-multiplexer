package proxy

import "time"

// TrackedQueries returns how many sessions and queries the query time limit
// follows.
func TrackedQueries(g *Gateway) (sessions, queries int) {
	if g.limits == nil {
		return 0, 0
	}
	g.limits.mu.Lock()
	defer g.limits.mu.Unlock()
	for _, sq := range g.limits.sessions {
		queries += len(sq.queries)
	}
	return len(g.limits.sessions), queries
}

// SetFence replaces Options.Fence.
func SetFence(g *Gateway, fence func() bool) { g.fence = fence }

// SetDrainFence replaces Options.DrainFence.
func SetDrainFence(g *Gateway, fence func() bool) { g.drainFence = fence }

// MaxSessionQueries is the bound of the queries followed per session.
const MaxSessionQueries = maxSessionQueries

// SignRelayHeader returns the value of RelayHeader that a peer holding
// sessionKey signs at now for a request with method and path from addr.
func SignRelayHeader(sessionKey []byte, now time.Time, method, path, addr string) string {
	key, err := deriveRelayKey(sessionKey)
	if err != nil {
		panic(err)
	}
	return signRelay(key, now, method, path, addr)
}
