package proxy_test

import (
	"fmt"
	"testing"

	"quackmux/internal/engine"
	"quackmux/internal/engine/fake"
	"quackmux/internal/wire"
)

// catalogQueries returns quackmux_catalog_queries_total by "profile kind
// client_version".
func (h *harness) catalogQueries() map[string]float64 {
	h.t.Helper()
	mfs, err := h.met.Registry.Gather()
	if err != nil {
		h.t.Fatal(err)
	}
	out := map[string]float64{}
	for _, mf := range mfs {
		if mf.GetName() != "quackmux_catalog_queries_total" {
			continue
		}
		for _, m := range mf.GetMetric() {
			labels := map[string]string{}
			for _, l := range m.GetLabel() {
				labels[l.GetName()] = l.GetValue()
			}
			out[labels["profile"]+" "+labels["kind"]+" "+labels["client_version"]] += m.GetCounter().GetValue()
		}
	}
	return out
}

func (h *harness) catalogQuery(connID, sql string) []byte {
	h.t.Helper()
	return h.post(wire.PrepareRequest{SQL: sql}.Encode(wire.Header{ConnectionID: connID}), nil)
}

// The gateway counts the catalog queries (query uuid 0) of clients on
// profiles with catalogViews, and nothing else: other queries with uuid 0
// (transactions, DDL of the client's catalog), queries with a uuid, and
// catalog queries on profiles without catalogViews.
func TestCatalogQueriesAreCounted(t *testing.T) {
	h := newHarness(t, `
profiles:
  lake:
    catalogViews: true
`, nil)
	lake := h.connect("tok?user=alice&profile=lake", nil)
	plain := h.connect("tok?user=bob", nil)

	h.catalogQuery(lake, engine.ClientSchemasQuery)
	h.catalogQuery(lake, engine.ClientTablesQuery)
	h.catalogQuery(lake, engine.ClientTablesQuery)
	h.catalogQuery(lake, "SELECT schema_oid, sql, 'table', comment FROM duckdb_tables()")
	h.catalogQuery(lake, "BEGIN TRANSACTION")
	h.catalogQuery(lake, `CREATE TABLE "main"."x"("a" INTEGER);`)
	h.query(lake, engine.ClientTablesQuery) // a client query (uuid != 0)
	h.catalogQuery(plain, engine.ClientTablesQuery)

	got := h.catalogQueries()
	want := map[string]float64{
		"lake schemas v2.0.0": 1,
		"lake tables v2.0.0":  2,
		"lake unknown v2.0.0": 1,
	}
	if fmt.Sprint(got) != fmt.Sprint(want) {
		t.Errorf("quackmux_catalog_queries_total = %v, want %v", got, want)
	}
}

// Client versions get a label of their own up to a bound; beyond it, and for
// versions that are too long or not printable, they count as "other".
func TestCatalogQueriesBoundTheClientVersions(t *testing.T) {
	h := newHarness(t, `
profiles:
  default:
    catalogViews: true
limits:
  maxSessionsPerUser: 100
`, nil)
	connect := func(version string) string {
		t.Helper()
		body := h.post(wire.ConnectionRequest{
			AuthString: "tok?user=alice", ClientDuckDBVersion: version, ClientPlatform: "test_platform",
			MinSupportedVersion: 3, MaxSupportedVersion: 3, ClientID: "client-" + fmt.Sprint(len(version)), HeartbeatTimeoutSeconds: 60,
		}.Encode(wire.Header{}), nil)
		hdr, _, err := wire.DecodeConnectionResponse(body)
		if err != nil {
			t.Fatalf("connect %q: %v", version, err)
		}
		return hdr.ConnectionID
	}
	for i := range 40 {
		h.catalogQuery(connect(fmt.Sprintf("v2.0.%d", i)), engine.ClientTablesQuery)
	}
	h.catalogQuery(connect("v2.0.1\x00evil"), engine.ClientTablesQuery)
	got := h.catalogQueries()
	if len(got) != 33 || got["default tables other"] != 9 || got["default tables v2.0.0"] != 1 || got["default tables v2.0.31"] != 1 {
		t.Errorf("quackmux_catalog_queries_total has %d series: %v", len(got), got)
	}
}

// Sessions that a gateway adopted after a restart (or a handover) have no
// client version: the connection id does not carry it. They count as
// "adopted", not as clients that sent no version ("none"), and a client
// cannot pass itself off as either.
func TestCatalogQueriesOfAdoptedSessions(t *testing.T) {
	const extra = `
profiles:
  lake:
    catalogViews: true
`
	h1 := newHarness(t, extra, nil)
	connect := func(h *harness, version string) string {
		t.Helper()
		body := h.post(wire.ConnectionRequest{
			AuthString: "tok?user=alice&profile=lake", ClientDuckDBVersion: version, ClientPlatform: "test_platform",
			MinSupportedVersion: 3, MaxSupportedVersion: 3, ClientID: "client-" + version, HeartbeatTimeoutSeconds: 60,
		}.Encode(wire.Header{}), nil)
		hdr, _, err := wire.DecodeConnectionResponse(body)
		if err != nil {
			t.Fatalf("connect %q: %v", version, err)
		}
		return hdr.ConnectionID
	}
	known := connect(h1, "v2.0.1")
	h1.catalogQuery(known, engine.ClientTablesQuery)

	prov2 := fake.New()
	prov2.Adopt(h1.prov)
	h1.cancel()
	h2 := newHarness(t, extra, prov2)
	mustType(t, h2.heartbeat(known), wire.TypeSuccessResponse)
	h2.catalogQuery(known, engine.ClientTablesQuery)
	h2.catalogQuery(known, "SELECT schema_oid, sql, 'table', comment FROM duckdb_tables()")
	h2.catalogQuery(connect(h2, ""), engine.ClientTablesQuery)
	h2.catalogQuery(connect(h2, "adopted"), engine.ClientTablesQuery)
	h2.catalogQuery(connect(h2, "v2.0.1"), engine.ClientTablesQuery)

	got := h2.catalogQueries()
	want := map[string]float64{
		"lake tables adopted":  1,
		"lake unknown adopted": 1,
		"lake tables none":     1,
		"lake tables other":    1,
		"lake tables v2.0.1":   1,
	}
	if fmt.Sprint(got) != fmt.Sprint(want) {
		t.Errorf("quackmux_catalog_queries_total = %v, want %v", got, want)
	}
	if views := h2.sessions.List("alice", ""); len(views) != 4 {
		t.Errorf("%d sessions after the restart, want the adopted one and three new ones", len(views))
	}
}
