# quackmux – ein Kyuubi für DuckDB Quack

**quackmux** ist ein Gateway für [Quack](https://duckdb.org/docs/2.0/quack/overview), das
Client-Server-Protokoll von DuckDB 2.0. DuckDB-Clients verbinden sich wie mit einem normalen Quack-Server:

```sql
CREATE SECRET (TYPE quack, TOKEN 'mein-token', SCOPE 'quack:quackmux.example.com:9494');
ATTACH 'quack:quackmux.example.com:9494' AS lake (DISABLE_SSL true);
FROM lake.query('SELECT 42');
```

Das Gateway authentifiziert den Client und entscheidet anhand von Optionen, auf welcher **Engine** die
Verbindung landet. Eine Engine ist ein Kubernetes-Pod mit DuckDB und `quack_serve`. quackmux startet Engines
bei Bedarf, multiplext Sessions darauf und räumt nach Timeouts auf, genau wie Apache Kyuubi das für Spark tut.

| Share-Level | Verhalten |
|---|---|
| `CONNECTION` | eigener Pod pro `ATTACH`, wird beim `DETACH` beendet |
| `USER` *(Default)* | ein Pod pro Benutzer, von allen seinen Sessions geteilt |
| `GROUP` | ein Pod pro Gruppe |
| `SERVER` | ein Pod für alle |

Dazu kommen **Subdomains** (mehrere getrennte Engines je Owner), **Pools** (N Engines pro Key, RANDOM/POLLING),
ein **Warm-Pool** vorgestarteter Pods für schnelle `CONNECTION`-Sessions und **persistente Profile** mit einem
eigenen Volume pro Benutzer, Gruppe oder Subdomain (`profiles.<name>.persistence`, siehe
[deploy/kubernetes/README.md](deploy/kubernetes/README.md#persistente-daten)).

## Optionen setzen

Option über den Token. Das funktioniert mit jedem Client-Transport:

```sql
CREATE SECRET (TYPE quack, TOKEN 'mein-token?share_level=connection&profile=l',
               SCOPE 'quack:quackmux.example.com:9494');
```

Option als HTTP-Header (`EXTRA_HTTP_HEADERS` des Secrets). Das geht nicht zusammen mit `ssl_fingerprint`
([TLS](docs/tls.md)):

```sql
CREATE SECRET (TYPE quack, TOKEN 'mein-token', SCOPE 'quack:quackmux.example.com:9494',
               EXTRA_HTTP_HEADERS MAP {'X-Quackmux-Share-Level': 'server', 'X-Quackmux-Subdomain': 'bi'});
```

| Option | Header | Werte |
|---|---|---|
| `share_level` | `X-Quackmux-Share-Level` | `connection`, `user`, `group`, `server` |
| `subdomain` | `X-Quackmux-Subdomain` | `[a-z0-9-]`, max. 32 Zeichen (Default `default`) |
| `profile` | `X-Quackmux-Profile` | ein in der Konfiguration definiertes Engine-Profil; in Kubernetes die Größen `xs`, `s` (Default), `m`, `l`, `xl` |
| `group` | `X-Quackmux-Group` | Gruppe für `GROUP` (Default: erste Gruppe des Benutzers) |
| `memory` | `X-Quackmux-Memory` | Speicher der Engine, z. B. `12Gi`, `12GiB`, `1536Mi`, `8G`; nur bei Profilen mit `sizing` |
| `cpu` | `X-Quackmux-Cpu` | CPU der Engine in Kernen (`2`, `1.5`) oder Millikernen (`500m`); nur bei Profilen mit `sizing` |

Welche Kombinationen ein Benutzer wählen darf, regeln Profile (`allowedShareLevels`, `allowedUsers`,
`allowedGroups`, Grenzen wie `maxEnginesPerUser`) und `overrides` in der Konfiguration.

### Engine-Größen

Die Kubernetes-Konfiguration bringt fünf Größen als Profile mit; ohne Option gilt `s`:

| Größe | CPU | Speicher | `memory_limit` | Auslagerung | Share-Levels |
|---|---|---|---|---|---|
| `xs` | 0,5 | 2 Gi | 1.5GB | 4 GiB | alle |
| `s` | 1 | 4 Gi | 3GB | 8 GiB | alle |
| `m` | 2 | 8 Gi | 6GB | 16 GiB | alle |
| `l` | 4 | 16 Gi | 12GB | 32 GiB | `user`, `connection`; höchstens 2 pro Benutzer |
| `xl` | 8 | 32 Gi | 24GB | 64 GiB | `user`, `connection`; höchstens 1 pro Benutzer |

Mit `s` anfangen; die nächste Größe lohnt sich, wenn Queries viel auslagern oder an der Grenze der Auslagerung
scheitern. Jede Größe ist eine eigene Engine. Werte, Regeln, Grenzen pro Größe und die Vererbung zwischen Profilen
(`profileDefaults`, `extends`): [deploy/kubernetes/README.md](deploy/kubernetes/README.md#engine-größen).

Erlaubt ein Profil es (`profiles.<name>.sizing`, in der mitgelieferten Konfiguration aus), wählen Clients Speicher
und CPU auch selbst, z. B. `TOKEN 'mein-token?memory=12Gi&cpu=3'`: Das Profil skaliert dann in seinen eigenen
Verhältnissen (`memory_limit`, Auslagerung, `threads`), innerhalb der Grenzen, die der Betreiber setzt
([Größe frei wählen](deploy/kubernetes/README.md#größe-frei-wählen-sizing)).

Eigene Profile bringen neben der Größe eigenes Setup-SQL mit: Secrets, angehängte Kataloge und Datenbanken,
Einstellungen, die jede Engine des Profils vor der ersten Session ausführt; Clients wählen sie mit
`profile=<name>`. Vorlage und Ablauf: [Eigene Profile mit Setup-SQL](deploy/kubernetes/README.md#eigene-profile-mit-setup-sql).

## Session-Management

| Mechanismus | Default | Wirkung |
|---|---|---|
| `session.idleTimeout` | 6 h | Session ohne Query wird geschlossen. Heartbeats zählen nicht. |
| Heartbeat-Lease | Client-Lease + 15 s | Stumme Clients werden erkannt, das Gateway schickt `DISCONNECT` an die Engine. Der Quack-Server selbst räumt solche Verbindungen nie auf. |
| `session.maxLifetime` | aus | Harte Obergrenze pro Session. |
| `limits.queryTimeout` | aus | Längste Laufzeit einer Query, das Abholen des Ergebnisses eingeschlossen (`COMMIT` und `ROLLBACK` ausgenommen). Wartet danach ein Request der Query auf die Engine, bricht das Gateway sie dort ab, auch wenn der Client die Session inzwischen geschlossen hat, sonst beim nächsten Request für sie; der Client bekommt einen Fehler, die Session bleibt. Eine Query, deren Ergebnis niemand abholt, kann auf der Engine weiterlaufen; eine harte Grenze dort setzt `SET GLOBAL max_execution_time` im `initSQL`. Profile und `overrides` ersetzen den Wert ([Design, 5.3](docs/design.md#53-query-zeitlimit)). |
| `engine.idleTimeout` | CONNECTION 0, sonst 30 min | Engine ohne Sessions wird beendet. |
| `engine.startupTimeout` | 180 s | Start-Budget für einen Pod. |
| `engine.maxLifetime` / `drainTimeout` | aus / 1 h | Alte Engines werden gedrained: keine neuen Sessions, alte laufen aus. |
| `engine.replaceOnSpecChange` | an | Ändert sich ein Profil, werden Engines rollierend ersetzt. |
| Neustart / Failover | – | Gateway-Connection-IDs sind versiegelte Routen (AES-GCM). Sessions überleben Neustarts und Leader-Wechsel, Engines werden wiedergefunden. Mit HA übergibt ein Leader, der herunterfährt, ohne Lücke (make-before-break, Kubernetes ≥ 1.28); nur ein Absturz ist für Clients sichtbar. |
| `server.drainTimeout` | 30 s, mit `ha.enabled` 9 min | Beim Herunterfahren meldet sich das Gateway ab, nimmt nichts Neues mehr an und lässt laufende Requests so lange auslaufen, gezählt ab dem Schließen des Quack-Ports; erst danach endet es. Kurz vor Ablauf bekommen Queries, die noch auf ihre Engine warten, einen Fehler. Ohne HA ist jeder Rollout eine kurze Unterbrechung (`Recreate`); ohne Unterbrechung ersetzen lässt sich das Gateway nur mit HA, dort bedient ein Nachfolger schon während des Drains; mit HA beginnt die Frist erst nach Übergabe und `ha.deregistrationDelay`. Früherer Name: `server.shutdownTimeout`. |
| `ha.handoverTimeout` | 20 s | Ein Leader, der herunterfährt, gibt die Lease sofort frei, behält aber Label und Readiness und hält die Requests, die ihn erreichen, bis ein Nachfolger bedient, und leitet sie dann an ihn weiter (signiert, höchstens ein Weiterleiten); bedient binnen dieser Frist keiner, lehnt er sie ab. Ein Follower hält und leitet Requests, die ihn erreichen, ebenso weiter. Muss unter 30 s bleiben (`http_timeout` von Clients mit `ssl_fingerprint`) und sollte mindestens `2,2 × ha.retryPeriod` + 3 s betragen, sonst gibt die Übergabe oft auf (`quackmux validate` warnt). Die Grace-Period des Pods deckt `ha.handoverTimeout` + 2 s (Entfernen des Labels) + `ha.deregistrationDelay` + `server.drainTimeout` ab. |
| `ha.deregistrationDelay` | 3 s | So lange nach dem Entfernen seines Labels hält ein Leader, der herunterfährt, seinen Quack-Port noch offen und leitet weiter, was kube-proxy ihm noch schickt; danach beginnt der Drain. |
| `engine.closeOrphanedConnections` | an (`static`: aus) | Nach einem Neustart räumt das Gateway die Verbindungen von Clients ab, die in der Downtime gestorben sind: Verbindungen ohne Session, deren Engine-Lease abgelaufen ist (nach `session.backendHeartbeatTimeout` plus `session.heartbeatGrace`, 1 h 15 s). |

## Schnellstart

```powershell
go build -o bin/quackmux.exe ./cmd/quackmux
```

```powershell
bin/quackmux.exe validate -config examples/config.local.yaml
```

Für die lokale Entwicklung startet der Provider `process` DuckDB-CLI-Prozesse statt Pods:

```powershell
bin/quackmux.exe serve -config examples/config.local.yaml
```

Kubernetes (Kustomize):

```powershell
kubectl apply -k deploy/kubernetes/base
```

Oder mit Helm, in einen vorhandenen Namespace ([deploy/helm/quackmux](deploy/helm/quackmux/README.md)):

```powershell
helm install quackmux deploy/helm/quackmux -n quackmux -f meine-werte.yaml
```

Details zu Secrets, Images und HA stehen in [deploy/kubernetes/README.md](deploy/kubernetes/README.md).
Releases veröffentlichen Binaries und Images für amd64 und arm64 (`ghcr.io/lldeters/quackmux`,
`ghcr.io/lldeters/duckdb-engine`); CI und Release-Ablauf beschreibt [docs/releasing.md](docs/releasing.md).

## Aufbau

| Pfad | Inhalt |
|---|---|
| [cmd/quackmux](cmd/quackmux) | Binary (`serve`, `validate`, `token`, `hash-token`) |
| [internal/wire](internal/wire) | Quack-Wire-Codec (Header, Handshake, Fehler, Kontrollnachrichten) |
| [internal/proxy](internal/proxy) | Quack-Endpoint: Handshake, Routing, Header-Rewrite, Streaming/Puffern |
| [internal/session](internal/session) | Sessions, versiegelte Connection-IDs, Timeouts, Adoption |
| [internal/engine](internal/engine) | Engine-Lebenszyklus, Pools, Warm-Pool, Provider-Schnittstelle |
| [internal/engine/kubernetes](internal/engine/kubernetes) | Engines als Pods (Informer, Secrets, Phasen) |
| [internal/engine/process](internal/engine/process), [internal/engine/static](internal/engine/static) | lokale Prozesse bzw. extern betriebene Quack-Server |
| [internal/auth](internal/auth) | Authentifizierung `static` (Token-Hashes), `jwt` (Keys/JWKS), `none` |
| [internal/policy](internal/policy) | Optionen, Defaults, Overrides, Rechte |
| [internal/admin](internal/admin), [internal/ha](internal/ha) | Admin-API, Metriken, Leader-Election |
| [images/engine](images/engine) | Engine-Image (DuckDB 2.0 + quack/httpfs, tini, FIFO-Entrypoint, Autorisierungs-Makro für geteilte Engines) |
| [deploy/kubernetes](deploy/kubernetes) | Manifeste (RBAC, NetworkPolicy, Overlays `dev`/`ha`) |
| [deploy/helm/quackmux](deploy/helm/quackmux) | Helm-Chart mit denselben Objekten (`ha.enabled` wie `overlays/ha`) |
| [examples](examples) | Beispielkonfigurationen und Client-SQL |
| [test/e2e](test/e2e) | End-to-End-Tests mit echtem DuckDB (Docker Compose, kind) |
| [docs](docs) | [Deployment](docs/deployment.md) (Schritt für Schritt in einen eigenen Cluster), [Design](docs/design.md), [Protokoll](docs/protocol.md), [TLS](docs/tls.md) (Zertifikate, `ssl_fingerprint`) |

## Tests

```powershell
go test ./... -count=1
```

Die Unit- und Integrationstests laufen gegen einen protokolltreuen Fake-Quack-Server und brauchen weder Docker
noch DuckDB. Die E2E-Tests in [test/e2e](test/e2e) prüfen das Zusammenspiel mit echten DuckDB-2.0-Clients und
-Engines. GitHub Actions führt alles bei jedem Pull Request aus, die HA-Szenarien nächtlich
([docs/releasing.md](docs/releasing.md)).

## Lizenz

quackmux steht unter der [Apache License 2.0](LICENSE), Copyright 2026 Leif Deters ([NOTICE](NOTICE)): Jeder
darf es kostenlos nutzen, ändern und weitergeben, auch kommerziell, solange LICENSE und NOTICE dabei bleiben.

Die Release-Archive und Images enthalten außerdem Software Dritter unter deren Lizenzen, alle ohne Copyleft:
die Go-Module des Gateways (Apache 2.0, MIT, BSD; `THIRD_PARTY_LICENSES` in den Archiven, `/licenses` im
Gateway-Image, erzeugt mit [scripts/third-party-licenses.sh](scripts/third-party-licenses.sh)) und im
Engine-Image DuckDB mit den Extensions `quack` und `httpfs` (MIT, `/licenses` im Image,
[images/engine/licenses](images/engine/licenses)).
