> **Hinweis:** Entwurf eines Feature-Requests für duckdb/duckdb-iceberg, noch nicht eingereicht; der Maintainer
> reicht ihn ein. Hintergrund: [Kataloge pro Profil einschränken](../../deploy/kubernetes/README.md#kataloge-pro-profil-einschränken)
> und Issue #17 dieses Repositorys.

# Limit an attached Iceberg REST catalog to selected namespaces; let eager resolution skip tables it cannot load

**Where to file:** [duckdb/duckdb-iceberg](https://github.com/duckdb/duckdb-iceberg/issues/new/choose), as a feature
request.

**Before filing:**

* Search the issues and pull requests for "namespace filter", "include namespaces", "skip tables", "UNKNOWN" and
  "TABLE_RESOLUTION". Related, as of 2026-12-08: #605 (bypass attached catalogs when listing), #1290
  (`information_schema` with Glue is slow because the filter is applied after the scan), #468 (functions to list
  namespaces and tables), #1580 (inaccessible namespaces are skipped with a warning), #372 (non-Iceberg tables in
  Glue). Comment on an existing issue instead if one covers this.
* Repeat the reproduction with the latest DuckDB release and `UPDATE EXTENSIONS`, and update the versions below.
* Remove the section "Context" if the maintainers prefer short requests.

---

## Summary

Shared Iceberg REST catalogs (AWS Glue in particular) often hold namespaces and tables that belong to other tools in
the same account, for example AWS Cost and Usage Report tables for Athena, which are not Iceberg tables. DuckDB
enumerates the whole catalog whenever it is listed. Under `TABLE_RESOLUTION 'eager'` every table it cannot load
becomes a placeholder with one column `__` of type `UNKNOWN`. That placeholder breaks consumers that need every table
definition to bind, most visibly a Quack client `ATTACH` to a server that has the catalog attached.

Two options would make such catalogs usable without changing the catalog's permissions:

1. **A namespace filter at `ATTACH`**, for example

   ```sql
   ATTACH '111122223333' AS lake (TYPE iceberg, ENDPOINT_TYPE 'glue', SECRET glue,
       INCLUDE_NAMESPACES ['analytics', 'finance'],   -- or EXCLUDE_NAMESPACES [...]
       TABLE_RESOLUTION 'eager');
   ```

   Namespaces outside the filter are not listed and not looked up. Nested namespaces could match by prefix.
2. **Skip tables that cannot be loaded under eager resolution**, for example `SKIP_UNRESOLVABLE_TABLES true`: a table
   whose `LoadTable` fails (404, 403, metadata that cannot be parsed) is left out of the listing (with the warning
   DuckDB already logs) instead of being listed with an `UNKNOWN` column. Explicit references to such a table would
   still raise the load error.

Option 2 alone solves the Quack case. Option 1 solves it when the selected namespaces hold only tables that can be
loaded, and it also saves the list requests for namespaces nobody needs (#1290).

## Reproduction

DuckDB v2.0.0 (linux_amd64), extensions iceberg `4c0c0874c4`, avro `345c3f4e82`, httpfs `77392a7207`,
quack `f96420ed46`. A minimal Iceberg REST catalog (below) serves four namespaces:

| Namespace | Table | `LoadTable` |
|---|---|---|
| `analytics` | `orders` | 200, valid metadata |
| `cur` | `cur_report` | 404 `NoSuchIcebergTableException` (what Glue returns for a non-Iceberg table) |
| `secret` | `payroll` | 403 |
| `forbidden` | – | `ListTables` returns 403 |

```sql
LOAD httpfs; LOAD avro; LOAD iceberg;
CREATE SECRET rest (TYPE iceberg, CLIENT_ID 'id', CLIENT_SECRET 'x',
    OAUTH2_SERVER_URI 'http://127.0.0.1:18181/v1/oauth/tokens');
ATTACH 'warehouse' AS lake (TYPE iceberg, URI 'http://127.0.0.1:18181', SECRET rest,
    TABLE_RESOLUTION 'eager', READ_ONLY);
SELECT schema_name, table_name, column_name, data_type
FROM duckdb_columns() WHERE database_name = 'lake' ORDER BY ALL;
```

```
WARNING: Could not resolve the columns of Iceberg table 'cur.cur_report' while listing: GetTableInformation endpoint returned response code NotFound_404 with message "Input Glue table is not an iceberg table: cur.cur_report"
WARNING: GET http://127.0.0.1:18181/v1/namespaces/forbidden/tables returned status code Forbidden_403
WARNING: Could not resolve the columns of Iceberg table 'secret.payroll' while listing: GetTableInformation endpoint returned response code Forbidden_403 with message "not authorized: glue:GetTable on secret/payroll"
┌─────────────┬────────────┬─────────────┬───────────┐
│ schema_name │ table_name │ column_name │ data_type │
├─────────────┼────────────┼─────────────┼───────────┤
│ analytics   │ orders     │ amount      │ DOUBLE    │
│ analytics   │ orders     │ id          │ BIGINT    │
│ cur         │ cur_report │ __          │ UNKNOWN   │
│ secret      │ payroll    │ __          │ UNKNOWN   │
└─────────────┴────────────┴─────────────┴───────────┘
```

With the same `ATTACH` on a Quack server (`quack_serve`), a client `ATTACH` fails:

```
Binder Error: Failed to bind remote table lake.cur.cur_report while attaching quack catalog "remote": Catalog Error: Type with name UNKNOWN does not exist!
Did you mean "BIGINT"?
Quack ATTACH requires all remote table definitions to bind on the client.
For Iceberg tables listed with UNKNOWN column types, attach the Iceberg catalog on the server with TABLE_RESOLUTION 'eager'.
Alternatively, use quack_query() to run SQL on the server without ATTACH.
SQL: CREATE TABLE cur.cur_report(__ UNKNOWN);
```

The hint suggests `TABLE_RESOLUTION 'eager'`, which is already set. If the catalog lists only `analytics`, the
client `ATTACH` succeeds and shows `analytics.orders` only.

<details>
<summary>Minimal REST catalog used above (Python 3, standard library)</summary>

```python
import json, sys, time, uuid
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

TABLES = {"analytics": ["orders"], "cur": ["cur_report"], "secret": ["payroll"], "forbidden": ["x"]}

def metadata(ns, name):
    return {"format-version": 2, "table-uuid": str(uuid.uuid5(uuid.NAMESPACE_URL, ns + "." + name)),
            "location": f"s3://bucket/{ns}/{name}", "last-sequence-number": 0,
            "last-updated-ms": int(time.time() * 1000), "last-column-id": 2, "current-schema-id": 0,
            "schemas": [{"type": "struct", "schema-id": 0, "fields": [
                {"id": 1, "name": "id", "required": False, "type": "long"},
                {"id": 2, "name": "amount", "required": False, "type": "double"}]}],
            "default-spec-id": 0, "partition-specs": [{"spec-id": 0, "fields": []}], "last-partition-id": 999,
            "default-sort-order-id": 0, "sort-orders": [{"order-id": 0, "fields": []}], "properties": {},
            "snapshots": [], "snapshot-log": [], "metadata-log": [], "refs": {}}

class H(BaseHTTPRequestHandler):
    def send(self, code, body):
        data = json.dumps(body).encode()
        self.send_response(code)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        if self.command != "HEAD":
            self.wfile.write(data)

    def err(self, code, typ, msg):
        self.send(code, {"error": {"message": msg, "type": typ, "code": code}})

    def do_POST(self):
        self.rfile.read(int(self.headers.get("Content-Length") or 0))
        self.send(200, {"access_token": "tok", "token_type": "bearer", "expires_in": 3600,
                        "issued_token_type": "urn:ietf:params:oauth:token-type:access_token"})

    do_HEAD = lambda self: self.do_GET()

    def do_GET(self):
        p = self.path.split("?")[0].rstrip("/").split("/")
        p = p[p.index("v1") + 1:]
        if p == ["config"]:
            return self.send(200, {"defaults": {}, "overrides": {}})
        if p == ["namespaces"]:
            return self.send(200, {"namespaces": [[n] for n in TABLES]})
        if len(p) == 2:
            return self.send(200, {"namespace": [p[1]], "properties": {}})
        if len(p) == 3:
            if p[1] == "forbidden":
                return self.err(403, "ForbiddenException", "not authorized: glue:GetTables")
            return self.send(200, {"identifiers": [{"namespace": [p[1]], "name": t} for t in TABLES[p[1]]]})
        ns, t = p[1], p[3]
        if ns == "cur":
            return self.err(404, "NoSuchIcebergTableException", f"Input Glue table is not an iceberg table: {ns}.{t}")
        if ns == "secret":
            return self.err(403, "AccessDeniedException", f"not authorized: glue:GetTable on {ns}/{t}")
        self.send(200, {"metadata-location": f"s3://bucket/{ns}/{t}/metadata/00000.metadata.json",
                        "metadata": metadata(ns, t), "config": {}})

ThreadingHTTPServer(("127.0.0.1", int(sys.argv[1]) if len(sys.argv) > 1 else 18181), H).serve_forever()
```

</details>

## Context

The usual advice is to restrict the catalog identity (IAM, Lake Formation, the REST catalog's own grants) so that
the catalog lists only what the engine may read. That works, but:

* Non-Iceberg tables in a namespace the engine needs are still listed (Glue `ListTables` returns them), so the
  identity has to be scoped to individual table ARNs.
* Changing permissions in a shared catalog often needs another team (for Lake Formation, removing
  `IAMAllowedPrincipals` changes access for existing Athena users).
* A 403 on `ListNamespaces` hides the whole catalog (#802 by design), so the identity must be allowed to list,
  and whether a catalog filters or rejects depends on the implementation.

Workarounds today: one attached catalog per narrower warehouse where the catalog supports it, `quack_query()`
instead of a Quack `ATTACH`, or `iceberg_scan()` views per table, which go stale when tables are added.
`DETACH` works only on the whole catalog, and `DROP SCHEMA` on an attached REST catalog would delete the namespace.
