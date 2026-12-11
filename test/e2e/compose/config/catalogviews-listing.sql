-- catalogViews (quackmux): tables that a Quack client cannot bind reach it as
-- views (deploy/kubernetes/README.md, "Ungelöste Tabellen als Views").
--
-- An Iceberg catalog lists the tables it has not loaded yet (TABLE_RESOLUTION
-- 'lazy', or tables it cannot load) with a placeholder column of type UNKNOWN.
-- A Quack client binds every table definition of the engine at ATTACH and
-- fails on such a table. quackmux_catalog_views recognizes the client's query
-- for the table definitions and returns a variant that lists those tables as
-- views of the same name: the client resolves a view only when it is used, on
-- the engine, where DuckDB loads the table. Every other text it returns
-- unchanged. The authorization functions below return its result: a VARCHAR
-- result replaces the SQL of the query.
--
-- The built-in functions are called as system.main.<name>: a macro of the same
-- name in the main schema would take precedence over them.
CREATE OR REPLACE MACRO quackmux_catalog_views(sql) AS
    CASE
        WHEN system.main.length(sql) > 400 OR NOT system.main.contains(sql, 'duckdb_views()') THEN sql
        -- The table query of the quack extension in DuckDB 2.0.0 and 2.0.1
        -- (QuackTableSet::GetLoadQuery), with white space collapsed.
        WHEN system.main.trim(system.main.regexp_replace(sql, '\s+', ' ', 'g')) =
            ('SELECT schema_oid, sql, ''table'' FROM duckdb_tables() UNION ALL SELECT schema_oid, view_name, ''view'' FROM duckdb_views()' COLLATE c)
        THEN 'WITH t AS MATERIALIZED (SELECT schema_oid, sql, table_name, system.main.regexp_matches(sql, '' UNKNOWN(?:\[\])*[,)]'') AS unbound FROM system.main.duckdb_tables()) SELECT schema_oid, sql, ''table'' FROM t WHERE NOT unbound UNION ALL SELECT schema_oid, table_name, ''view'' FROM t WHERE unbound UNION ALL SELECT schema_oid, view_name, ''view'' FROM system.main.duckdb_views()'
        ELSE sql
    END;
-- For an engine without an authorization function (quack_nop_authorization).
CREATE OR REPLACE MACRO quackmux_authorize_views(connection_id, sql) AS quackmux_catalog_views(sql);
-- For a hardened engine (/usr/local/share/quackmux/authorize.sql in the init
-- SQL): the check of quackmux_authorize or quackmux_authorize_listing first.
-- authorize.sql replaces this placeholder of quackmux_check, which only lets
-- the macros below be created before it.
CREATE MACRO IF NOT EXISTS quackmux_check(sql, listing) AS
    system.main.error('quackmux_check is missing: read /usr/local/share/quackmux/authorize.sql in the init SQL');
CREATE OR REPLACE MACRO quackmux_authorize_views_hardened(connection_id, sql) AS
    CASE WHEN quackmux_check(sql, false) THEN quackmux_catalog_views(sql) END;
CREATE OR REPLACE MACRO quackmux_authorize_listing_views(connection_id, sql) AS
    CASE WHEN quackmux_check(sql, true) THEN quackmux_catalog_views(sql) END;
CREATE TABLE whoami AS SELECT 'listing' AS engine;
CREATE TABLE unbound (id INTEGER, note VARCHAR DEFAULT ' UNKNOWN,');
INSERT INTO unbound (id) VALUES (42);
.read /usr/local/share/quackmux/authorize.sql
SET GLOBAL quack_authorization_function = 'quackmux_authorize_listing';
SET GLOBAL quack_authorization_function = CASE current_setting('quack_authorization_function')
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
