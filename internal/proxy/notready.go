package proxy

import (
	"net/http"
	"time"

	"quackmux/internal/wire"
)

// ReasonNotLeader is the reason Options.Ready gives on a follower, a replica
// that does not lead (and did not lead in its current term). Quack traffic
// should never reach a follower: the Service of the HA overlay selects the
// leader's pod by its label. Requests that do (a Service without that
// selector, a port-forward to a follower) count with outcome "not_leader",
// and a warning says so. Other reasons, such as a leader that is stepping
// down, count as "not_ready".
const ReasonNotLeader = "not the leader"

// notLeaderWarnInterval rate-limits the warning about Quack requests that
// reach a replica that does not lead.
const notLeaderWarnInterval = time.Minute

// NotReadyHeader marks an answer that the gateway gave itself because it
// did not serve the request: the request did not run, and may be sent again.
// A relaying gateway sends a request again only after an answer that carries
// it (relay.go): engines cannot set it, since the gateway never passes the
// headers of an engine's answer on, and the relay removes it from the
// answers it copies to the client.
const NotReadyHeader = "X-Quackmux-Not-Ready"

// writeNotReady answers with an ERROR_RESPONSE (HTTP 200) that the gateway
// gives itself for a request that did not run (NotReadyHeader). msg starts
// with notReadyPrefix.
func writeNotReady(w http.ResponseWriter, msg string) {
	w.Header().Set(NotReadyHeader, "1")
	writeError(w, msg, wire.ExceptionConnection, false)
}

// refuseNotReady answers a request on a replica that does not serve. It does
// not read the body: the request did not run, and the client may send it
// again (a relaying gateway does, see NotReadyHeader). As always, the answer
// is an ERROR_RESPONSE with HTTP 200.
func (g *Gateway) refuseNotReady(w http.ResponseWriter, r *http.Request, why string, start time.Time) {
	writeNotReady(w, notReadyPrefix+": "+why)
	outcome := "not_ready"
	if why == ReasonNotLeader {
		outcome = "not_leader"
		if relayedByPeer(r) {
			// A peer relayed it here as to the replica that serves, and this
			// one no longer leads (a change of leader): no Service routes
			// Quack traffic to a follower. The peer sends it again.
			g.log.Debug("a relayed request reached this replica, which does not lead (a change of leader); "+
				"the relaying gateway sends it again", "remote", r.RemoteAddr)
		} else {
			g.warnNotLeader(r, false)
		}
	}
	g.count(wire.TypeInvalid, outcome, start)
}

// warnNotLeader logs, at most once per notLeaderWarnInterval, that a Quack
// request reached a replica that does not lead; relayed says whether the
// replica relays such requests to the leader (hold.go) or refuses them.
func (g *Gateway) warnNotLeader(r *http.Request, relayed bool) {
	now := time.Now().UnixNano()
	last := g.notLeaderWarned.Load()
	if now-last < int64(notLeaderWarnInterval) || !g.notLeaderWarned.CompareAndSwap(last, now) {
		return
	}
	if relayed {
		g.log.Warn("Quack requests reach this replica, although it does not lead; it relays them to the leader "+
			"(quackmux_requests_total{outcome=\"relayed\"}), which costs a hop: with leader election every Service that routes "+
			"Quack traffic to the gateway should select the label quackmux.io/leader=true",
			"remote", r.RemoteAddr)
		return
	}
	g.log.Warn("Quack requests reach this replica, although it does not lead (quackmux_requests_total{outcome=\"not_leader\"}); "+
		"with leader election every Service that routes Quack traffic to the gateway must select the label quackmux.io/leader=true",
		"remote", r.RemoteAddr)
}
