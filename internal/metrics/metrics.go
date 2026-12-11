// Package metrics defines the gateway's Prometheus metrics in one place.
package metrics

import (
	"sync"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"
)

// Outcome values of quackmux_requests_total for requests a gateway relays
// to the replica that serves (package proxy, relay.go).
const (
	// OutcomeRelayed: the serving gateway's answer reached the client.
	OutcomeRelayed = "relayed"
	// OutcomeRelayFailed: the relay could not deliver an answer of the
	// serving gateway; the client got an ERROR_RESPONSE instead (or, when
	// the answer broke off midway, a cut-off response). A held request that
	// could not be relayed for another reason than time (a peer certificate
	// that does not match, the shutdown) counts so too; it did not run.
	OutcomeRelayFailed = "relay_failed"
	// OutcomeHeldTimeout: no gateway replica served within ha.handoverTimeout
	// while the request was held (or the handover gave up holding); it did
	// not run.
	OutcomeHeldTimeout = "held_timeout"
)

// Metrics holds all collectors. Every component gets the same instance;
// tests simply create their own with New.
type Metrics struct {
	Registry *prometheus.Registry

	SessionsOpen     *prometheus.GaugeVec
	SessionsOpened   *prometheus.CounterVec
	SessionsClosed   *prometheus.CounterVec
	ConnectFailures  *prometheus.CounterVec
	AuthFailures     *prometheus.CounterVec
	Engines          *prometheus.GaugeVec
	EngineStarts     *prometheus.CounterVec
	EngineStartTime  *prometheus.HistogramVec
	EngineTerminated *prometheus.CounterVec
	// EngineResets counts the resets of idle engines (resetOnIdle).
	EngineResets *prometheus.CounterVec
	// EngineDeadlineRenewals counts the renewals of the gateway deadlines
	// of engine pods (engine.gatewayTimeout) by result;
	// EngineDeadlineMinRemaining is the shortest time an armed engine had
	// left when the last round renewed it (NaN without armed engines).
	EngineDeadlineRenewals     *prometheus.CounterVec
	EngineDeadlineMinRemaining prometheus.Gauge
	Requests                   *prometheus.CounterVec
	RequestSeconds             *prometheus.HistogramVec
	Bytes                      *prometheus.CounterVec
	InFlight                   prometheus.Gauge
	IsLeader                   prometheus.Gauge
	// QueryTimeouts counts queries cancelled at their time limit
	// (limits.queryTimeout and the profile and override values).
	QueryTimeouts *prometheus.CounterVec
	// CatalogQueries counts the catalog queries of Quack clients on
	// profiles with catalogViews, by profile, kind (schemas, tables or
	// unknown: not recognized, so catalog views cannot rewrite it) and
	// client version ("adopted" for adopted sessions, whose version the
	// gateway does not know).
	CatalogQueries *prometheus.CounterVec

	// LeaderLabel and LeaderLabelUpdates follow the label quackmux.io/leader
	// on the gateway's own pod. Only leader election (ha.enabled) uses them:
	// they are registered by RegisterLeaderLabel.
	LeaderLabel        prometheus.Gauge
	LeaderLabelUpdates *prometheus.CounterVec
	leaderLabelOnce    sync.Once

	// OrphanSweeps and OrphansClosed follow the sweep of the connections
	// that no session adopted after a takeover (package session, orphans.go).
	OrphanSweeps  *prometheus.CounterVec
	OrphansClosed prometheus.Counter

	// RelaySeconds is how long relaying a request to the gateway replica
	// that serves took (waits and retries included), by result (package
	// proxy, relay.go).
	RelaySeconds *prometheus.HistogramVec
	// HoldSeconds is how long a request waited for a gateway replica to
	// serve before it was relayed or served here, by result (package proxy,
	// hold.go).
	HoldSeconds *prometheus.HistogramVec
}

// New creates all collectors and registers them on a fresh registry (those
// of RegisterLeaderLabel only when that is called).
func New() *Metrics {
	r := prometheus.NewRegistry()
	r.MustRegister(collectors.NewGoCollector(), collectors.NewProcessCollector(collectors.ProcessCollectorOpts{}))
	m := &Metrics{
		Registry: r,
		SessionsOpen: prometheus.NewGaugeVec(prometheus.GaugeOpts{
			Name: "quackmux_sessions", Help: "Open sessions.",
		}, []string{"share_level", "profile"}),
		SessionsOpened: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "quackmux_sessions_opened_total", Help: "Sessions opened (adopted=true for sessions recovered after a restart).",
		}, []string{"share_level", "profile", "adopted"}),
		SessionsClosed: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "quackmux_sessions_closed_total", Help: "Sessions closed, by reason.",
		}, []string{"reason"}),
		ConnectFailures: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "quackmux_connect_failures_total", Help: "Failed connection handshakes, by reason.",
		}, []string{"reason"}),
		AuthFailures: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "quackmux_auth_failures_total", Help: "Authentication failures.",
		}, []string{"method"}),
		Engines: prometheus.NewGaugeVec(prometheus.GaugeOpts{
			Name: "quackmux_engines", Help: "Engines by state.",
		}, []string{"state", "share_level", "profile"}),
		EngineStarts: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "quackmux_engine_starts_total", Help: "Engine launches by result.",
		}, []string{"profile", "result"}),
		EngineStartTime: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Name: "quackmux_engine_start_seconds", Help: "Time from launch to ready.",
			Buckets: []float64{0.5, 1, 2, 3, 5, 8, 13, 21, 34, 55, 89, 144, 233},
		}, []string{"profile"}),
		EngineTerminated: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "quackmux_engines_terminated_total", Help: "Engines terminated, by reason.",
		}, []string{"reason"}),
		EngineResets: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "quackmux_engine_resets_total",
			Help: "Resets of idle engines of profiles with resetOnIdle, by profile and result (clean: nothing to detach; detached: databases detached; failed: the reset failed and the engine was terminated; unknown_baseline: the databases the engine started with were unknown and it was terminated).",
		}, []string{"profile", "result"}),
		EngineDeadlineRenewals: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "quackmux_engine_deadline_renewals_total",
			Help: "Renewals of the gateway deadline of engine pods (engine.gatewayTimeout) by result: ok, failed, " +
				"not_found, expired (passed, not renewed), disarmed (deadline switched off).",
		}, []string{"result"}),
		EngineDeadlineMinRemaining: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "quackmux_engine_deadline_min_remaining_seconds",
			Help: "Shortest time an armed engine had left before it stops itself when the last round renewed the " +
				"deadlines (NaN without armed engines).",
		}),
		Requests: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "quackmux_requests_total", Help: "Quack requests by message type and outcome.",
		}, []string{"type", "outcome"}),
		RequestSeconds: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Name: "quackmux_request_seconds", Help: "Quack request latency by message type.",
			Buckets: prometheus.ExponentialBuckets(0.001, 4, 10),
		}, []string{"type"}),
		RelaySeconds: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Name: "quackmux_relay_seconds",
			Help: "Time spent relaying Quack requests to the gateway replica that serves, waits for it and retries included, by result " +
				"(relayed: its answer reached the client; relay_failed: the client got an error instead; not_sent: the request went " +
				"nowhere and was answered locally; client_gone, client_error: the client left or broke off its request).",
			Buckets: prometheus.ExponentialBuckets(0.001, 4, 10),
		}, []string{"result"}),
		HoldSeconds: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Name: "quackmux_hold_seconds",
			Help: "Time a Quack request waited on a gateway replica that does not serve (a follower, a leader that starts or hands " +
				"over) until a replica served, by result (relayed: it went to the replica that serves; local: this replica " +
				"served or answered it; timeout: none served within ha.handoverTimeout; relay_failed: relaying it failed for " +
				"another reason, it did not run; client_gone: the client left).",
			Buckets: []float64{0.01, 0.05, 0.1, 0.25, 0.5, 1, 2, 5, 10, 20, 30},
		}, []string{"result"}),
		Bytes: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "quackmux_bytes_total", Help: "Proxied body bytes by direction (in=client->engine, out=engine->client).",
		}, []string{"direction"}),
		InFlight: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "quackmux_requests_in_flight", Help: "Requests currently being proxied.",
		}),
		IsLeader: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "quackmux_is_leader", Help: "1 if this replica serves traffic.",
		}),
		QueryTimeouts: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "quackmux_query_timeouts_total",
			Help: "Queries the gateway cancelled at their time limit, by profile and result (cancelled: the engine confirmed, or the query had not reached it; failed: the gateway could not cancel it on the engine).",
		}, []string{"profile", "result"}),
		CatalogQueries: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "quackmux_catalog_queries_total",
			Help: "Catalog queries of Quack clients (at ATTACH and after DDL) on profiles with catalogViews, by profile, kind (schemas; tables: the table query that catalog views rewrite on engines started with catalogViews; unknown: a query that lists the catalog but is not recognized, so tables the client cannot bind break its ATTACH again) and DuckDB version of the client (other beyond the first 32 versions; none: the client sent none; adopted: a session adopted after a gateway restart or handover, whose version the gateway does not know).",
		}, []string{"profile", "kind", "client_version"}),
		LeaderLabel: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "quackmux_leader_label", Help: "1 if this replica's pod carries the label quackmux.io/leader (as confirmed by the API server).",
		}),
		LeaderLabelUpdates: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "quackmux_leader_label_updates_total", Help: "Patches of the label quackmux.io/leader, by action (set, remove, remove_stale) and result.",
		}, []string{"action", "result"}),
		OrphanSweeps: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "quackmux_orphan_sweeps_total",
			Help: "Recovered engines checked for connections that no session adopted, by result (ok; failed: a listing or a probe failed; skipped: the engine was gone, its authorization function refused the listing or the leader lease was not fresh).",
		}, []string{"result"}),
		OrphansClosed: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "quackmux_orphaned_connections_closed_total",
			Help: "Connections on recovered engines that no session adopted and that the engine removed at the gateway's probe, their lease having run out.",
		}),
	}
	r.MustRegister(m.OrphanSweeps, m.OrphansClosed)
	r.MustRegister(m.SessionsOpen, m.SessionsOpened, m.SessionsClosed, m.ConnectFailures, m.AuthFailures,
		m.Engines, m.EngineStarts, m.EngineStartTime, m.EngineTerminated, m.EngineResets, m.EngineDeadlineRenewals,
		m.EngineDeadlineMinRemaining, m.Requests, m.RequestSeconds, m.RelaySeconds, m.HoldSeconds,
		m.Bytes, m.InFlight, m.IsLeader, m.QueryTimeouts, m.CatalogQueries)
	return m
}

// RegisterLeaderLabel registers LeaderLabel and LeaderLabelUpdates, so that
// gateways without leader election do not export them. It may be called
// more than once.
func (m *Metrics) RegisterLeaderLabel() {
	m.leaderLabelOnce.Do(func() { m.Registry.MustRegister(m.LeaderLabel, m.LeaderLabelUpdates) })
}
