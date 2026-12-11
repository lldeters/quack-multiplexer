package engine

import (
	_ "embed"
	"regexp"
	"strings"
	"unicode/utf8"
)

// Catalog views (profiles.<name>.catalogViews): the engine lists the tables
// that a Quack client cannot bind as views, so that its ATTACH does not fail
// on them (docs/iceberg-lazy-catalogs.md). The init SQL of such a profile
// creates the macros of catalogviews.sql before the profile's own init SQL,
// and selects the authorization function after it (catalogViewsSelectSQL).

// catalogViewsSQL creates the macros: quackmux_catalog_views, which rewrites
// the client's table query, and the authorization functions that return its
// result.
//
//go:embed catalogviews.sql
var catalogViewsSQL string

// catalogViewsSelectSQL switches the engine to the authorization function
// with catalog views that matches the one the init SQL left: none
// (quack_nop_authorization) or one of the hardened engine
// (images/engine/authorize.sql). It runs after the profile's init SQL, which
// may have read authorize.sql and switched to its listing variant, and stops
// the engine with an error for any other function: catalog views cannot be
// combined with it.
const catalogViewsSelectSQL = `SET GLOBAL quack_authorization_function = CASE current_setting('quack_authorization_function')
    WHEN 'quack_nop_authorization' THEN 'quackmux_authorize_views'
    WHEN 'quackmux_authorize_views' THEN 'quackmux_authorize_views'
    WHEN 'quackmux_authorize' THEN 'quackmux_authorize_views_hardened'
    WHEN 'quackmux_authorize_views_hardened' THEN 'quackmux_authorize_views_hardened'
    WHEN 'quackmux_authorize_listing' THEN 'quackmux_authorize_listing_views'
    WHEN 'quackmux_authorize_listing_views' THEN 'quackmux_authorize_listing_views'
    ELSE error(concat('catalogViews: the init SQL sets quack_authorization_function = ''',
        current_setting('quack_authorization_function'),
        ''', which catalog views cannot extend (only quackmux_authorize and quackmux_authorize_listing)'))
END;
`

// The queries a Quack client of DuckDB 2.0.0 and 2.0.1 sends when it loads
// the catalog of a server (at ATTACH and after every invalidation), each as a
// PREPARE_REQUEST with query uuid 0: first the schemas
// (QuackSchemaSet::GetLoadQuery), then the tables and views
// (QuackTableSet::GetLoadQuery). The texts are the same in the quack
// extension of both versions (f96420ed46, 3bc63c01f8).
const (
	ClientSchemasQuery = `
WITH RECURSIVE schema_tree AS (
	SELECT oid, database_name, [schema_name] AS schema_path
	FROM duckdb_schemas()
	WHERE parent_schema_oid IS NULL
	UNION ALL
	SELECT nested.oid, nested.database_name, list_append(parent.schema_path, nested.schema_name)
	FROM duckdb_schemas() nested
	JOIN schema_tree parent ON nested.parent_schema_oid = parent.oid
)
SELECT oid, database_name, schema_path, current_database()
FROM schema_tree
WHERE database_name NOT IN ('system', 'temp')
ORDER BY (database_name = current_database()) DESC, database_name, length(schema_path), schema_path
	`
	ClientTablesQuery = `
SELECT schema_oid, sql, 'table'
FROM duckdb_tables()
UNION ALL
SELECT schema_oid, view_name, 'view'
FROM duckdb_views()
	`
)

// Kinds of catalog queries (ClassifyCatalogQuery).
const (
	// CatalogQuerySchemas is the client's schema query.
	CatalogQuerySchemas = "schemas"
	// CatalogQueryTables is the client's table query, the one that catalog
	// views rewrite.
	CatalogQueryTables = "tables"
	// CatalogQueryUnknown is a query that lists schemas, tables or views
	// but is neither of the known ones: a client version whose table query
	// catalog views do not recognize, and whose ATTACH fails again on
	// tables it cannot bind.
	CatalogQueryUnknown = "unknown"
)

// catalogViewsMaxQueryChars is the length (in characters) above which
// quackmux_catalog_views returns a query unchanged without looking further.
const catalogViewsMaxQueryChars = 400

var (
	whiteSpaceRE = regexp.MustCompile(`\s+`)
	// catalogListingRE finds the table functions a catalog query lists the
	// catalog with.
	catalogListingRE = regexp.MustCompile(`(?i)\bduckdb_(?:schemas|tables|views)\s*\(`)
	normalizedTables = NormalizeCatalogQuery(ClientTablesQuery)
	normalizedSchema = NormalizeCatalogQuery(ClientSchemasQuery)
)

// NormalizeCatalogQuery collapses every run of white space in sql to one
// space and removes it at both ends, like quackmux_catalog_views does
// (regexp_replace(sql, '\s+', ' ', 'g') and trim).
func NormalizeCatalogQuery(sql string) string {
	return strings.Trim(whiteSpaceRE.ReplaceAllString(sql, " "), " ")
}

// ClassifyCatalogQuery tells which catalog query sql is, the text of a
// PREPARE_REQUEST with query uuid 0: CatalogQuerySchemas, CatalogQueryTables
// (exactly the queries quackmux_catalog_views rewrites), CatalogQueryUnknown
// for other queries that list schemas, tables or views, and "" for
// everything else (BEGIN, COMMIT and the DDL of the client's catalog).
func ClassifyCatalogQuery(sql string) string {
	if !catalogListingRE.MatchString(sql) {
		return ""
	}
	n := NormalizeCatalogQuery(sql)
	switch {
	case n == normalizedTables && utf8.RuneCountInString(sql) <= catalogViewsMaxQueryChars:
		return CatalogQueryTables
	case n == normalizedSchema:
		return CatalogQuerySchemas
	default:
		return CatalogQueryUnknown
	}
}
