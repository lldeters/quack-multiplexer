> **Hinweis:** Entwurf eines Feature-Requests für duckdb/duckdb-quack, noch nicht eingereicht; der Maintainer reicht
> ihn ein. Hintergrund: [Lazy angehängte Iceberg-Kataloge](../iceberg-lazy-catalogs.md) und Issue #15 dieses
> Repositorys.

# ATTACH: expose remote tables that do not bind on the client as remote views instead of failing

**Where to file:** [duckdb/duckdb-quack](https://github.com/duckdb/duckdb-quack/issues/new/choose), as a feature
request.

**Before filing:**

* Search the issues and pull requests for "Failed to bind remote table", "UNKNOWN", "TABLE_RESOLUTION" and
  "unbindable".
* Repeat the reproduction with the latest DuckDB release and `UPDATE EXTENSIONS`, and update the versions below.

---

## Summary

A Quack client `ATTACH` loads the definition of every table of every database the server has attached and binds each
one locally (`QuackTableSet`, `src/storage/quack_table.cpp`). If a single definition does not bind, the whole
`ATTACH` fails:

```
Binder Error: Failed to bind remote table lakehouse.ns0.t2 while attaching quack catalog "remote": Catalog Error: Type with name UNKNOWN does not exist!
Did you mean "JSON"?
Quack ATTACH requires all remote table definitions to bind on the client.
For Iceberg tables listed with UNKNOWN column types, attach the Iceberg catalog on the server with TABLE_RESOLUTION 'eager'.
Alternatively, use quack_query() to run SQL on the server without ATTACH.
SQL: CREATE TABLE ns0.t2(__ UNKNOWN);
```

The common case is an Iceberg REST catalog attached on the server with the default `TABLE_RESOLUTION 'lazy'`: its
tables are listed with a placeholder column `__ UNKNOWN` until they are first queried. On a server that several
clients share, one session that attaches such a catalog makes every later client `ATTACH` fail, and so does the next
catalog reload of the session that attached it (for example after `CREATE TABLE remote.main.x AS ...`).
`TABLE_RESOLUTION 'eager'` is not a full way out: it loads every table on the first listing (minutes for large
catalogs), and tables that cannot be loaded (non-Iceberg tables in AWS Glue, missing permissions) still get the
placeholder.

**Proposal:** when a remote table definition does not bind, create the entry as a remote view instead, the way the
client already handles remote views (`QuackViewCatalogEntry::CreateViewSQL`, `FROM quack_query_by_name(<catalog>,
'FROM <remote name>')`). The view is evaluated on the server when it is used, where the table resolves normally.

* An `ATTACH` option to choose the behaviour, for example `UNBINDABLE_TABLES 'view'` (default) or `'error'` (today's
  behaviour), or a setting such as `quack_unbindable_tables`.
* `view` as the default turns only failures into working entries: nothing that attaches today changes.
* Optionally a log message (or a warning) naming the tables that became views and why.

Implementation sketch: in the `catch` around `binder->BindCreateTableInfo(...)` in `QuackTableSet::QuackTableSet`,
build a `CreateViewInfo` for `parent.GetRemoteName(name)` with `QuackViewCatalogEntry::CreateViewSQL` (as in the
`view` branch below it) instead of throwing.

**Alternative:** let the server define the catalog listing, for example a table function `quack_catalog_tables()` on
the server that the client calls instead of its own `duckdb_tables()`/`duckdb_views()` query. A server could then
decide how to present tables that do not bind without knowing the client's SQL.

## Evidence that views work for such tables

We get the proposed behaviour today on the server side: the server's `quack_authorization_function` recognizes the
client's table query (`SELECT schema_oid, sql, 'table' FROM duckdb_tables() UNION ALL SELECT schema_oid, view_name,
'view' FROM duckdb_views()`) and returns a variant that reports tables whose definition contains `UNKNOWN` as
`'view'` rows. With DuckDB 2.0.0 on the server and 2.0.0 and 2.0.1 clients:

* the client `ATTACH` succeeds, also while another session keeps a lazily attached catalog open;
* `SELECT id, c1 FROM remote.lakehouse.ns1.t0 WHERE id = 7` on such a view reaches the server as
  `SELECT id, c1 FROM lakehouse.ns1.t0 WHERE (id = 7)` (the whole query is pushed down), and `count(*)` as
  `SELECT count_star() FROM ...`;
* `DESCRIBE` works; `INSERT ... VALUES` works (pushed down); `INSERT ... SELECT` from a local table fails
  (`... is not an table`), which is acceptable for entries that could not be bound at all.

This depends on the text of the client's catalog query, an internal detail, which is why we would prefer the client
to handle it.

## Reproduction

Server and client DuckDB v2.0.1 (linux_amd64), extensions quack `3bc63c01f8`, iceberg `f979b5b28a`, avro
`4176191c96`, httpfs `f71cfdb4bf`. Same result with server and client on DuckDB v2.0.0 (quack `f96420ed46`, iceberg
`4c0c0874c4`) and with mixed versions. Any Iceberg REST catalog works, here
`apache/iceberg-rest-fixture` with S3 provided by moto:

```
moto_server -H 127.0.0.1 -p 5000        # then create bucket "warehouse"
docker run --network host -e CATALOG_WAREHOUSE=s3://warehouse/ \
  -e CATALOG_IO__IMPL=org.apache.iceberg.aws.s3.S3FileIO -e CATALOG_S3_ENDPOINT=http://127.0.0.1:5000 \
  -e CATALOG_S3_PATH__STYLE__ACCESS=true -e AWS_REGION=us-east-1 \
  -e AWS_ACCESS_KEY_ID=test -e AWS_SECRET_ACCESS_KEY=test apache/iceberg-rest-fixture
```

Server:

```sql
LOAD httpfs; LOAD avro; LOAD iceberg; LOAD quack;
CREATE SECRET (TYPE s3, KEY_ID 'test', SECRET 'test', ENDPOINT '127.0.0.1:5000', URL_STYLE 'path',
    USE_SSL false, REGION 'us-east-1');
ATTACH 'warehouse' AS lakehouse (TYPE iceberg, ENDPOINT 'http://127.0.0.1:8181', AUTHORIZATION_TYPE 'none');
CREATE SCHEMA lakehouse.ns0;
CREATE TABLE lakehouse.ns0.t1 (id BIGINT, c1 BIGINT);
CREATE TABLE lakehouse.ns0.t2 (id BIGINT, c1 BIGINT);
SELECT count(*) FROM lakehouse.ns0.t1;   -- resolves t1 only
SELECT listen_uri FROM quack_serve('quack:127.0.0.1:9494', token := 'test-token-0123');
```

(Detaching and re-attaching `lakehouse` before `quack_serve` shows the plain lazy case.)

Client:

```sql
LOAD quack;
CREATE SECRET (TYPE quack, TOKEN 'test-token-0123', SCOPE 'quack:127.0.0.1:9494');
ATTACH 'quack:127.0.0.1:9494' AS remote;
-- Binder Error: Failed to bind remote table lakehouse.ns0.t2 while attaching quack catalog "remote": ...
```

Expected with the proposal: the `ATTACH` succeeds, `remote.lakehouse.ns0.t1` is a table, `remote.lakehouse.ns0.t2` a
view, and `SELECT * FROM remote.lakehouse.ns0.t2` returns its rows (resolving the table on the server).
