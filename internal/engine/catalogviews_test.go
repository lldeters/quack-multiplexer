package engine

import (
	"os"
	"strings"
	"testing"

	"quackmux/internal/config"
	"quackmux/internal/wire"
)

func TestClassifyCatalogQuery(t *testing.T) {
	for _, tc := range []struct {
		name, sql, want string
	}{
		{"tables", ClientTablesQuery, CatalogQueryTables},
		{"schemas", ClientSchemasQuery, CatalogQuerySchemas},
		// quackmux_catalog_views collapses white space, like the classifier.
		{"tables on one line", "SELECT schema_oid, sql, 'table' FROM duckdb_tables() UNION ALL SELECT schema_oid, view_name, 'view' FROM duckdb_views()", CatalogQueryTables},
		{"tables with other white space", "\r\n  SELECT  schema_oid,\tsql, 'table'\n\nFROM duckdb_tables()\fUNION ALL SELECT schema_oid, view_name, 'view' FROM duckdb_views()  ", CatalogQueryTables},
		// The macro looks no further at texts of more than 400 characters.
		{"tables padded beyond 400 characters", ClientTablesQuery + strings.Repeat(" ", 400), CatalogQueryUnknown},
		// A client version with another table query: catalog views do not
		// rewrite it.
		{"tables with another column", "SELECT schema_oid, sql, 'table', comment FROM duckdb_tables() UNION ALL SELECT schema_oid, view_name, 'view', comment FROM duckdb_views()", CatalogQueryUnknown},
		{"tables in other case", strings.ToUpper(ClientTablesQuery), CatalogQueryUnknown},
		{"views only", "SELECT schema_oid, view_name FROM duckdb_views ()", CatalogQueryUnknown},
		// The other queries with uuid 0 of the client's catalog.
		{"begin", "BEGIN TRANSACTION", ""},
		{"commit", "COMMIT", ""},
		{"create table", `CREATE TABLE "main"."x"("a" INTEGER);`, ""},
		{"drop view", `DROP VIEW "main"."duckdb_tables_copy"`, ""},
		{"listing of the gateway", "SELECT connection_id FROM quack_active_connections()", ""},
		{"empty", "", ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := ClassifyCatalogQuery(tc.sql); got != tc.want {
				t.Errorf("ClassifyCatalogQuery(%q) = %q, want %q", tc.sql, got, tc.want)
			}
		})
	}
}

// The schema query is the one a DuckDB 2.0.0 client sent at ATTACH (recorded
// in the wire package's test data), byte for byte.
func TestClientSchemasQueryIsTheRecordedOne(t *testing.T) {
	msg, err := os.ReadFile("../wire/testdata/duckdb-v2.0.0/prepare-catalog-request.bin")
	if err != nil {
		t.Fatal(err)
	}
	h, hlen, err := wire.ParseHeader(msg)
	if err != nil {
		t.Fatal(err)
	}
	if h.Type != wire.TypePrepareRequest {
		t.Fatalf("recorded message has type %v", h.Type)
	}
	p, err := wire.DecodePrepareRequestBody(msg[hlen:])
	if err != nil {
		t.Fatal(err)
	}
	if p.QueryUUID != (wire.Hugeint{}) {
		t.Errorf("query uuid %v, want 0", p.QueryUUID)
	}
	if p.SQL != ClientSchemasQuery {
		t.Errorf("recorded schema query differs:\n%q\nwant\n%q", p.SQL, ClientSchemasQuery)
	}
}

// catalogviews.sql recognizes exactly the normalized table query that the
// classifier knows, and nothing else of the client.
func TestCatalogViewsSQLRecognizesTheTablesQuery(t *testing.T) {
	literal := "'" + strings.ReplaceAll(NormalizeCatalogQuery(ClientTablesQuery), "'", "''") + "' COLLATE c"
	if strings.Count(catalogViewsSQL, " COLLATE c") != 1 || !strings.Contains(catalogViewsSQL, literal) {
		t.Errorf("catalogviews.sql does not compare with the normalized table query %s", literal)
	}
	if !strings.Contains(catalogViewsSQL, "system.main.length(sql) > 400 ") {
		t.Errorf("catalogviews.sql does not stop at %d characters", catalogViewsMaxQueryChars)
	}
	// Every macro the selection names is created.
	for _, name := range []string{"quackmux_authorize_views", "quackmux_authorize_views_hardened", "quackmux_authorize_listing_views"} {
		if !strings.Contains(catalogViewsSQL, "CREATE OR REPLACE MACRO "+name+"(connection_id, sql) AS") {
			t.Errorf("catalogviews.sql does not create %s", name)
		}
		if !strings.Contains(catalogViewsSelectSQL, "THEN '"+name+"'") {
			t.Errorf("catalogViewsSelectSQL does not select %s", name)
		}
	}
}

func TestRenderInitSQLWithCatalogViews(t *testing.T) {
	p := config.Profile{
		Settings:     map[string]string{"threads": "4"},
		InitSQL:      "USE memory;\n.read /usr/local/share/quackmux/authorize.sql",
		CatalogViews: true,
	}
	got := RenderInitSQL(p)
	want := "SET threads = '4';\n" + catalogViewsSQL +
		"USE memory;\n.read /usr/local/share/quackmux/authorize.sql\n;\n" + catalogViewsSelectSQL
	if got != want {
		t.Errorf("RenderInitSQL =\n%s\nwant\n%s", got, want)
	}
	// Without init SQL of its own.
	if got, want := RenderInitSQL(config.Profile{CatalogViews: true}), catalogViewsSQL+catalogViewsSelectSQL; got != want {
		t.Errorf("RenderInitSQL without init SQL =\n%s\nwant\n%s", got, want)
	}
	// Without catalogViews nothing changes.
	p.CatalogViews = false
	if got := RenderInitSQL(p); strings.Contains(got, "quackmux_catalog_views") || strings.Contains(got, "quack_authorization_function") {
		t.Errorf("RenderInitSQL without catalogViews:\n%s", got)
	}
	// Every statement of the macros ends with ";" at the end of a line, so
	// that the init SQL may follow.
	if !strings.HasSuffix(catalogViewsSQL, ";\n") || !strings.HasSuffix(catalogViewsSelectSQL, ";\n") {
		t.Error("the catalog views SQL does not end with a terminated statement")
	}
}
