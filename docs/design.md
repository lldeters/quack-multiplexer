# quackmux – Design

quackmux ist ein Multi-Tenant-Gateway für das DuckDB-Quack-Protokoll, nach dem Vorbild von Apache Kyuubi.
DuckDB-Clients verbinden sich per `ATTACH 'quack:<gateway>'` mit dem Gateway. Das Gateway authentifiziert sie
und wählt anhand von Optionen (Share-Level, Subdomain, Profil) eine *Engine* aus. Eine Engine ist ein Pod mit
DuckDB 2.0 und `quack_serve`. Das Gateway startet Engines bei Bedarf und multiplext Sessions darauf. Es räumt
Sessions und Engines nach Timeouts wieder ab.

```
 DuckDB-Client ──HTTP(S) POST /quack──▶ quackmux ──HTTP POST /quack──▶ Engine-Pod (DuckDB + quack_serve)
 (ATTACH)                                 │  ▲                          Engine-Pod …
                                          ▼  │ Watch/Create/Delete
                                    Kubernetes-API (Pods, Secrets, PVCs, Lease)
```

## 1. Protokoll-Grundlagen (Quack v3, DuckDB 2.0)

* Ein einziger Endpoint: `POST /quack`, Body = DuckDB-`BinarySerializer`-Objekte:
  `Header-Objekt | Body-Objekt | optionaler Roh-Blob` (Chunks bei `FETCH_RESPONSE`/`SEND_DATA_REQUEST`).
  Antworten kommen **immer mit HTTP 200**; Fehler sind `ERROR_RESPONSE`-Nachrichten. Bei Nicht-200 meldet der
  Client nur „Failed to send message“.
* Header: `{1: type (u8), 2: connection_id (string, entfällt wenn leer), 3: client_query_id (optional_idx)}`.
* Der Server vergibt die `connection_id` im Header der `CONNECTION_RESPONSE`. An ihr hängt serverseitig ein
  eigener DuckDB-`Connection`-Kontext: Transaktionen, temporäre Tabellen, `SET`-Variablen, laufende Query und
  Result-Cache. **Alle Requests einer Verbindung müssen deshalb dieselbe Engine erreichen.**
* Authentifizierung: `auth_string` im Body von `CONNECTION_REQUEST`. Der Server ruft
  `quack_authentication_function(connection_id, auth_string, server_token)` auf. Standard ist der Token-Vergleich.
* Heartbeat-Lease: Der Client schlägt `heartbeat_timeout_seconds` vor (Default 60 s) und sendet etwa alle
  `timeout/3` Sekunden einen `HEARTBEAT_REQUEST`. Jede gültige Nachricht verlängert die Lease. **Der Server prüft
  die Lease aber nur lazy**, also erst beim nächsten Request dieser Verbindung. Verbindungen abgestürzter Clients
  bleiben ohne fremdes Zutun ewig liegen. Das Gateway räumt sie aktiv per `DISCONNECT` ab; die von Clients, die
  starben, während kein Gateway lief, stößt es nach einer Übernahme an, sobald ihre Lease abgelaufen ist
  (Abschnitt 6, „Verwaiste Verbindungen“).
* Optionen kann der Client nur über zwei Wege mitgeben:
  1. `EXTRA_HTTP_HEADERS` im `quack`-Secret. Sie gehen an jeden HTTP-Request, aber nur über den
     httpfs-Transport, nicht bei SSL-Fingerprint-Pinning.
  2. Den Token selbst. Er gelangt bei jedem Transport ins Gateway.

  Die URI kennt keinen Pfad (`quack:host:port`).

Details und Byte-Layouts: [protocol.md](protocol.md).

## 2. Begriffe

| Begriff | Bedeutung |
|---|---|
| **Session** | Eine Quack-Verbindung eines Clients (ein `ATTACH` bzw. ein `quack_query`-Aufruf). Entspricht einer Kyuubi-Session. |
| **Engine** | Ein DuckDB-Prozess mit Quack-Server, in Kubernetes ein Pod. Entspricht einer Kyuubi-Engine. |
| **Engine-Key** | `(ShareLevel, Owner, Subdomain, Profil, Größe, PoolIndex)`. Sessions mit gleichem Key teilen sich eine Engine. Die Größe ist leer, außer der Client wählt mit `memory`/`cpu` eine eigene (`profiles.<name>.sizing`). |
| **Profil** | Engine-Typ: Image, Ressourcen, Init- und Post-Start-SQL, DuckDB-Settings, Pod-Template, Pool-Größe, Rechte. |
| **Backend-Connection-ID** | Die von der Engine vergebene `connection_id`. |
| **Gateway-Connection-ID** | Die ID, die der Client sieht: eine versiegelte Route (siehe 4.2). |

## 3. Share-Levels (wie Kyuubi)

| Share-Level | Owner im Engine-Key | Wirkung |
|---|---|---|
| `CONNECTION` | Session-ID | Jede Session bekommt einen eigenen Pod. Er wird beendet, sobald die Session endet (`engine.idleTimeout.CONNECTION = 0`). Optional gibt es einen Warm-Pool vorgestarteter Pods. |
| `USER` (Default) | Benutzername | Ein Pod pro Benutzer (und Subdomain/Profil), geteilt von allen Sessions dieses Benutzers. |
| `GROUP` | Gruppenname | Ein Pod pro Gruppe. Der Benutzer muss Mitglied sein. Option `group` wählt die Gruppe, Default ist die erste Gruppe. |
| `SERVER` | – | Ein Pod für alle (pro Subdomain/Profil). |

Die **Subdomain** (`[a-z0-9-]`, max. 32 Zeichen) erlaubt mehrere getrennte Engines je Owner, etwa
`subdomain=etl` und `subdomain=adhoc`. Bei `CONNECTION` ist sie bedeutungslos.

Ein **Pool** (`profile.pool.size = N`, `selectPolicy = RANDOM|POLLING`) verteilt Sessions gleichen Keys auf N
Engines, wie `kyuubi.engine.pool.*`. Vorsicht: Jede Engine hat ihren eigenen Datenbankzustand. Pools eignen sich
deshalb nur für zustandslose Workloads, zum Beispiel Lesen aus einem Data Lake oder DuckLake.

## 4. Request-Verarbeitung

### 4.1 Verbindungsaufbau (`CONNECTION_REQUEST`)

1. Body vollständig lesen (Limit 64 KiB) und strikt dekodieren. Unbekannte Felder führen zu einem Fehler.
   Der Client muss Protokollversion 3 unterstützen.
   Verbindungen von Engines (`client_id` mit dem Präfix `quackmux-engine:`) lehnt das Gateway hier ab, noch vor
   der Authentifizierung (Schleifenschutz, unten).
2. Token zerlegen: `<credential>[?option=wert&option=wert…]`.
3. Credential authentifizieren (`none` | `static` | `jwt`). Ergebnis ist die Identität `{User, Groups}`.
4. Optionen auflösen. Priorität: Token-Optionen > `X-Quackmux-*`-Header > passende `overrides[].defaults` >
   globale `defaults`. Danach Policy prüfen: Share-Level und Profil erlaubt, Gruppenmitgliedschaft, Limits pro
   Benutzer und global.
5. Engine-Key bilden. Pool-Index per Select-Policy wählen.
6. `engines.Acquire(key)`: Gibt es eine READY-Engine, wird sie genutzt. Startet gerade eine, wartet der Request.
   Sonst wird eine neue gestartet und auf READY gewartet (Startup-Timeout). Gleichzeitige Connects auf denselben
   Key teilen sich einen Start (Single-Flight). Der Start läuft weiter, auch wenn der wartende Client abbricht.
7. Den Request an die Engine weiterleiten. `auth_string` wird durch das Engine-Token ersetzt, der
   Heartbeat-Timeout auf `[session.minHeartbeatTimeout, session.maxHeartbeatTimeout]` geklemmt.
8. Antwortet die Engine mit `CONNECTION_RESPONSE`, wird geprüft, dass die Engine Version 3 spricht. Dann legt das
   Gateway die Session an und ersetzt die Backend-Connection-ID im Response-Header durch die
   Gateway-Connection-ID. Ein `ERROR_RESPONSE` geht unverändert an den Client. Bei `must_invalidate` gilt die
   Engine als FAILED.
9. Scheitert der Connect auf einer eigens gestarteten `CONNECTION`-Engine, wird diese sofort beendet.

**Schleifenschutz.** Eine Session kann ihre Engine einen Quack-Server anhängen lassen (`ATTACH 'quack:…'` in
`remote.query`, `quack_query`). Ist das ein quackmux-Gateway, landet die Verbindung wieder auf einer Engine, mit
demselben Token auf derselben: Die Engine hält dann eine Session zu sich selbst, bleibt belegt (Idle-Timeout und
`resetOnIdle` greifen erst, wenn `session.idleTimeout` die Session schließt) und listet jede Tabelle doppelt. Die Provider `kubernetes` und `process` setzen deshalb in
jeder Engine `QUACK_CLIENT_ID=quackmux-engine:<Engine-ID>`. DuckDB übernimmt den Wert beim Laden der Quack-Extension
als `quack_default_client_id` und schickt ihn als `client_id` im `CONNECTION_REQUEST` mit; ein fremder Quack-Server
nimmt ihn an. Das Gateway lehnt dieses Präfix in Schritt 1 ab, vor der Authentifizierung, so dass weder Engine noch
Session entstehen (`ExceptionPermission`, Metrik-Grund `loop`). Beim Provider `kubernetes` setzt der Launch die
Variable außerhalb des Spec-Hashes, wie die Gateway-Deadline (Abschnitt 7). Verworfen: eine NetworkPolicy (der
Quack-Port des Gateways ist für alle Clients offen, der Weg über Ingress oder Load Balancer bleibt, und `ipBlock` mit
Pod-Adressen wertet nicht jedes CNI aus), die Absenderadresse (NAT und Ingress verbergen die Engine, beim Provider
`process` ist sie immer 127.0.0.1), `custom_user_agent` (lässt sich nur vor dem Öffnen der Datenbank setzen) und ein
eigener HTTP-Header per Secret (`EXTRA_HTTP_HEADERS`: ginge an jeden Host im Scope des Secrets).

### 4.2 Gateway-Connection-ID (versiegelte Route)

`qm` + base64url(nonce ‖ AES-256-GCM(binärer Payload) ‖ Tag). Der Nonce besteht aus 12 Zufallsbytes und ist
zugleich die Session-ID. Der Payload enthält:

* Version
* Engine-UID: 8 Bytes, abgeleitet aus der Pod-ID
* Backend-Connection-ID: 16 Bytes Hex-Rohdaten
* Erstellzeit
* Heartbeat-Timeout
* Benutzer: bis 40 Bytes, sonst ein Digest

**Längengrenze:** Der DuckDB-Client schreibt den SEND_DATA-Header in einen festen 256-Byte-Puffer und wirft eine
`InternalException`, wenn `64 + len(connection_id) + 36 > 256`. Die Exception invalidiert die *gesamte*
Client-Datenbank. Gateway-IDs dürfen deshalb höchstens 156 Bytes lang sein. quackmux erzeugt typisch ~90 und
höchstens ~140 Zeichen und lehnt alles ab, was länger würde.

* **Vertraulich:** Die Backend-Connection-ID ist ein Bearer-Credential für die Engine-Session. Das Gateway gibt sie
  nie im Klartext an den Client. Die Engine selbst listet sie jeder Session, die `quack_active_connections()`
  aufrufen darf: ohne Härtung jeder, mit dem Makro `quackmux_authorize_listing` genau über das Listing des Gateways
  (Abschnitt 10). Benutzen kann eine fremde ID nur, wer den Port der Engine direkt erreicht.
* **Authentisch:** Ein Client kann keine Route zu fremden Engines fälschen.
* **Selbstbeschreibend:** Jeder Gateway-Prozess mit demselben Schlüssel kann den Request routen, auch nach einem
  Neustart oder Leader-Failover ohne gemeinsamen Session-Store. Unbekannte, aber gültige IDs werden *adoptiert*
  (siehe 6).

### 4.3 Alle anderen Nachrichten

1. Header lesen. Er ist klein und wird per Peek auf die ersten Bytes gelesen. Typ prüfen: nur Client-Requests.
2. Route entsiegeln. Gelingt das nicht, antwortet das Gateway mit `ERROR_RESPONSE "Invalid connection id"`, mit
   identischem Text wie der Server.
3. Session suchen:
   * offen: weiter;
   * Tombstone, also vom Gateway geschlossen: präziser Fehler, z. B. „quackmux: session closed: idle timeout
     (6h0m0s) – DETACH and ATTACH again“;
   * unbekannt: adoptieren, wenn die Engine existiert und die Backend-Verbindung noch kennt. Das prüft das
     Gateway einmal per HEARTBEAT an die Engine, was zugleich die Engine-Lease erneuert. Weil das Gateway jede
     Session, die es schließt, bei der Engine abmeldet, kommen geschlossene Sessions so auch nach Ablauf ihres
     Tombstones oder nach einem Neustart nicht zurück (DuckDB-Clients senden weiter Heartbeats). Ist die
     wiedergefundene Engine gerade nicht ready oder nicht erreichbar, folgt ein vorübergehender Fehler ohne
     Invalidierung. Fehlt die Engine ganz, gibt es einen `must_invalidate`-Fehler „engine no longer exists“.
4. Aktivität verbuchen:
   * `lastSeen`: jede Nachricht.
   * `lastActive`: alle außer `HEARTBEAT_REQUEST`.
   * `inFlight++` bis zum Ende der Antwort.

   `HEARTBEAT_REQUEST` und `DISCONNECT_MESSAGE` beantwortet das Gateway **selbst**:
   * **Heartbeats:** Das Gateway besitzt die Client-Lease. Von der Engine fordert es eine längere Lease an
     (`session.backendHeartbeatTimeout`, Default 1 h) und erneuert sie selbst per Keepalive, spätestens nach
     einem Drittel davon. Das gilt auch, während ein Request läuft: Die Engine erneuert die Lease nur beim
     Eingang einer Nachricht, und eine lange Query bringt währenddessen keine. Gezählt wird ab dem Senden
     eines Requests, nicht ab seiner Antwort. Eine hängende Engine kann so nie den Heartbeat-Thread des
     Clients blockieren, und damit auch nicht sein `DETACH`.
   * **DISCONNECT:** Das Gateway bestätigt sofort, denn der Client wartet nur 2 s. Der Abbau der
     Engine-Verbindung läuft im Hintergrund, mit Query-Zeitlimit unter Umständen erst nach dem Limit einer Query
     der Session (Abschnitt 5.3).
5. Header neu schreiben (Backend-Connection-ID einsetzen, `client_query_id` übernehmen). Den Rest des Bodys
   unverändert weitergeben, `Content-Length` anpassen.
   * Die Engine (cpp-httplib) bricht Verbindungen ab, die mehr als 5 s stocken. Deshalb puffert das Gateway
     Requests bis 100 MiB und Responses bis 64 MiB komplett im Speicher. Das Gesamtbudget liegt bei 1 GiB. Damit
     bringt ein langsamer Client die Engine nie in den Timeout. Ein Benutzer belegt davon höchstens
     `server.upstream.maxBufferedBytesPerUser` (Default ein Viertel des Budgets), damit ein einzelner Benutzer
     mit vielen großen Uploads die anderen nicht ins Streaming drängt.
   * Größere Nachrichten oder ein erschöpftes Budget werden gestreamt.
   * Requests über 100 MiB, also über dem Engine-Limit, lehnt das Gateway sofort mit einem Quack-Fehler ab.
6. Antwort weitergeben. Ein FETCH kann serverseitig lange blockieren, deshalb gibt es kein Response-Timeout. Die
   ersten Bytes werden gepeekt:
   * `ERROR_RESPONSE` wird vollständig gelesen und ausgewertet. Bei „Invalid connection id“ oder
     „Connection heartbeat lease expired“ wird die Session tot markiert. Bei `must_invalidate` geht die Engine
     auf FAILED.
   * `SUCCESS_RESPONSE` auf `DISCONNECT_MESSAGE` schließt die Session („client disconnect“).
7. Transportfehler zur Engine:
   * Vor der Antwort: `ERROR_RESPONSE`. Ist die Engine weg, mit `must_invalidate`.
   * Mitten im Stream: Die Client-Verbindung wird hart abgebrochen (`http.ErrAbortHandler`), damit der Client
     keine gekürzte, aber gültig aussehende Antwort sieht.

## 5. Lebenszyklen

### 5.1 Session

```
           connect ok                     DISCONNECT ok / Fehler „Invalid connection id“
 (neu) ───────────────▶ OPEN ─────────────────────────────────────────────▶ CLOSED (Tombstone, TTL 1h)
                         │  idle timeout | max lifetime | Admin-Kill | Engine-Drain-Timeout | Zugang entzogen
                         ├──────────────▶ CLOSING ── CANCEL(wildcard) + DISCONNECT an Engine ──▶ CLOSED
                         │  keine Nachricht seit heartbeatTimeout + heartbeatGrace (Client tot)
                         └──────────────▶ CLOSING ── DISCONNECT an Engine (räumt Backend auf) ──▶ CLOSED
```

* `session.idleTimeout` (Default 6 h, wie `kyuubi.session.idle.timeout`): keine Query-Nachricht und kein
  laufender Request für diese Dauer. Heartbeats zählen **nicht** als Aktivität.
* `session.maxLifetime` (Default aus): harte Obergrenze.
* Lease-Ablauf: keine Nachricht (auch kein Heartbeat) für `heartbeatTimeout + heartbeatGrace` bei
  `inFlight == 0`.
* Bei jedem Schließen wird die Session von der Engine abgemeldet (`sessions--`).
* Scheitert das `DISCONNECT` an die Engine (Engine kurz nicht erreichbar), wiederholt das Gateway es nach 1 s und
  nach 3 s und loggt danach eine Warnung. Eine Engine, die die Verbindung nicht mehr kennt, gilt als erledigt.
  Bleibt die Verbindung auf der Engine, läuft sie wie eine verwaiste Verbindung bis zum Ende ihrer Lease aus
  (Abschnitt 6).
* Wird der Zugang entzogen (Abschnitt 8), schließt das Gateway die Session bei der nächsten Prüfung, auch während
  eines Requests, und bricht ihre Query ab.
* Mit Query-Zeitlimit kann das `DISCONNECT` an die Engine warten, bis das Limit mit den Queries der Session fertig ist
  (Abschnitt 5.3, „Schließen der Session“).

### 5.2 Engine

```
 Acquire ──▶ STARTING ──ready──▶ READY ──(maxLifetime | Spec geändert | Admin-Drain)──▶ DRAINING
               │  startupTimeout / Pod failed           │ idle ≥ idleTimeout(level) & sessions=0
               ▼                                         ▼                    sessions=0 oder drainTimeout
             FAILED ──(failedRetention)──▶ TERMINATING ◀──────────────────────────┘
                                              │ Pod gelöscht
                                              ▼
                                            GONE (aus Registry entfernt)
```

* `engine.idleTimeout` pro Share-Level: CONNECTION 0 (sofort), USER/GROUP/SERVER 30 min (wie
  `kyuubi.session.engine.idle.timeout`). Profile können überschreiben.
* `engine.startupTimeout` (Default 180 s, wie `kyuubi.session.engine.initialize.timeout`).
* `engine.maxLifetime` (Default aus): DRAINING nimmt keine neuen Sessions an. Neue Sessions bekommen eine neue
  Engine, bestehende laufen aus. Nach `drainTimeout` werden sie geschlossen.
* `engine.replaceOnSpecChange` (Default an): Jede Engine trägt den Hash ihrer gerenderten Spec. Ändert sich ein
  Profil, gehen alte Engines auf DRAINING. Das ergibt ein „Rolling Update“ ohne Abbruch laufender Sessions.
* Persistente Profile (Abschnitt 7): höchstens eine Engine pro Schlüssel, in jedem Zustand. Eine Nachfolgerin
  startet erst, wenn die vorige GONE ist. Fällig gewordene Engines (Spec geändert, `maxLifetime`) nehmen weiter
  Sessions an, auch neue, enden, sobald sie idle sind (wiedergefundene frühestens nach `recoveryGrace`), und
  werden `drainTimeout` nach der Fälligkeit gedrained. Den Zeitpunkt der Fälligkeit vermerkt das Gateway an der
  Engine (Pod-Annotation `quackmux.io/replace-due`), ein Neustart verschiebt die Frist also nicht. Eine neue
  Session ohne bedienende Engine wartet im Rahmen von `startupTimeout`, bis die vorige Engine GONE ist, sonst
  scheitert sie mit „the previous engine of this key still holds its data volume“; FAILED-Engines beendet sie
  dafür sofort. Starten, dafür beenden und warten darf nur ein Gateway mit frischer Lease (Abschnitt 6). All das
  gilt für Engines, die das Volume nutzen; Engines des Profils ohne Volume (vor dem Einschalten von
  `persistence` gestartet) nehmen keine Sessions an und werden gedrained wie veraltete Engines anderer Profile.
* `profiles.<name>.resetOnIdle` (Default aus; Provider `kubernetes` und `process`): Ein `ATTACH` gilt für die ganze
  Engine, und ein lazy angehängter Iceberg-Katalog lässt jedes spätere Quack-`ATTACH` scheitern
  (`Type with name UNKNOWN does not exist`). Mit `resetOnIdle` listet das Gateway die Datenbanken einer USER-,
  GROUP- oder SERVER-Engine, sobald der Provider sie bereit meldet (`SELECT database_name FROM duckdb_databases()`
  über eine eigene Verbindung mit dem Engine-Token), schreibt die Liste als Pod-Annotation
  `quackmux.io/baseline-databases` und setzt die Engine erst dann auf READY. Bereit heißt hier: Der Quack-Server
  antwortet (Readiness-Probe). Das `initSQL` ist dann gelaufen, das `postStartSQL` womöglich noch nicht; die
  Validierung warnt deshalb bei `ATTACH`/`DETACH` im `postStartSQL`. Ein gescheitertes Listing (etwa
  `quackmux_authorize` vor der Härtung) wiederholt das Gateway jede Sekunde bis zum Ende des Start-Timeouts; danach
  ist die Engine FAILED, und `Message` nennt den letzten Fehler, auch wartenden Clients. Sinkt die Zahl der
  Sessions auf 0, ohne Reservierung und laufende Requests, und hatte die Engine seit dem letzten Zurücksetzen eine
  Session, löst das Gateway jede Datenbank, die nicht im Ausgangsstand steht (`DETACH DATABASE IF EXISTS`), und
  prüft mit einem zweiten Listing (höchstens 1 min). Neue Sessions der Engine warten so lange. Scheitert das, oder
  fehlt eine Datenbank des Ausgangsstands, wird die Engine beendet. Direkt vor dem `DETACH` prüft das Gateway die
  Leader-Lease (Abschnitt 6) erneut; ist sie nicht mehr frisch, bricht es ab, ohne die Engine zu beenden.
  Wiedergefundene Engines (Abschnitt 6) listet das Gateway nicht neu: Den Ausgangsstand liest es aus der
  Annotation, auch wenn ein anderes Gateway sie erst später schreibt. Es behandelt sie als benutzt und setzt sie
  zurück, sobald sie nach ihrem eigenen `recoveryGrace` (ab ihrer Registrierung) ohne Session sind; ohne
  Annotation beendet es sie dann. Eine Session, die es adoptieren soll (Abschnitt 6), sieht während eines Zurücksetzens
  eine vorübergehende Ablehnung; hat ein Zurücksetzen dieses Gateway-Prozesses Datenbanken gelöst, lehnt es jede
  weitere Adoption auf dieser Engine mit `must_invalidate` ab und schließt ihre Verbindung: Solche Sessions hat ein
  früherer Prozess geöffnet, also vor dem Zurücksetzen. Weitergereichte Requests zählen ab vor `Session.Begin` als
  laufend, so dass ein Zurücksetzen nicht zwischen Adoption und erstem Request beginnt. Das Zurücksetzen startet
  `DetachSession`, also bevor das `DISCONNECT` der letzten Session an die Engine geht; das `DETACH` stört diese
  Verbindung nicht. Parallele Sessions, Secrets, Einstellungen und Tabellen in der Engine-Datenbank deckt es nicht
  ab (Betriebsdoku: `deploy/kubernetes/README.md`, „Kataloge, die Sessions anhängen“).
* Fremde Namespaces eines angehängten Katalogs filtert das Gateway nicht, weder im Katalog-Traffic noch über die
  Autorisierungsfunktion der Engine: Das hinge an der internen Katalog-SQL des DuckDB-Clients und versteckte
  Tabellen still. Einschränken lässt sich ein Katalog nur über die Identität, mit der die Engine ihn abfragt
  (`serviceAccountName` pro Profil). Gemessen mit DuckDB v2.0.0: Unter `TABLE_RESOLUTION 'eager'` werden Tabellen,
  die die Engine nicht laden kann, zu Platzhaltern mit einer Spalte vom Typ `UNKNOWN`, an denen jedes
  Quack-`ATTACH` scheitert; die Validierung warnt bei einem Iceberg-`ATTACH` ohne eager im `initSQL` oder
  `postStartSQL` (Betriebsdoku: `deploy/kubernetes/README.md`, „Kataloge pro Profil einschränken“).
* `profiles.<name>.catalogViews` (Default aus; Provider `kubernetes` und `process`): ungelöste Tabellen als Views.
  Das Gateway setzt die Makros aus `internal/engine/catalogviews.sql` vor das `initSQL` und wählt danach per
  `SET GLOBAL quack_authorization_function` eine Variante der bisherigen Funktion (keine, `quackmux_authorize` oder
  `quackmux_authorize_listing`). Sie ersetzt die Tabellen-Katalogabfrage des Quack-Clients (Text von DuckDB 2.0.0
  und 2.0.1, Leerzeichen normalisiert) durch eine, die Tabellen mit `UNKNOWN`-Spalte als Views liefert. Views
  bindet der Client nicht, er legt sie als `quack_query_by_name` an; ihre Abfrage löst die Tabelle auf der Engine
  lazy auf. Anders als ein Filter versteckt das keine Tabelle, und ein unbekannter Text bleibt unverändert
  (Verhalten wie ohne die Option). Das Gateway zählt die Katalogabfragen (`query_uuid {0,0}`) solcher Profile
  (`quackmux_catalog_queries_total`) und warnt einmal je Client-Version bei einer unbekannten. Verworfen: eager
  (scheitert an nicht ladbaren Tabellen und dauert), das Umschreiben im Gateway (hinge zusätzlich an Framing und
  Antwortformat). Analyse und Messungen: [docs/iceberg-lazy-catalogs.md](iceberg-lazy-catalogs.md).
* `engine.gatewayTimeout` (Provider `kubernetes`, Default max(2 h, 2 × `session.backendHeartbeatTimeout`), pro
  Profil überschreibbar, 0 aus): Engines stoppen sich selbst, wenn kein Gateway ihre Deadline so lange verlängert
  hat (Abschnitt 7). Ein zurückkehrendes Gateway meldet eine Engine mit abgelaufener Deadline als FAILED („gateway
  deadline passed“, Metrik-Grund `expired`), auch wenn ihr Pod noch läuft.
* Pod-Ereignisse kommen über einen Informer: Ready, Failed, gelöscht, `ImagePullBackOff` usw. Wird ein Pod extern
  gelöscht oder stürzt er ab, gehen seine Sessions auf CLOSED („engine terminated“). Folge-Requests bekommen
  `must_invalidate`.
* Die Pods haben `restartPolicy: Never`: Nach einem Absturz ist der In-Memory-Zustand ohnehin weg. Ein Neustart
  im selben Pod würde nur falsche Hoffnungen wecken. Eine Restart-Policy am Engine-Container (auch aus dem
  `podTemplate`) entfernt das Gateway; startet der Container trotzdem neu (`restartCount > 0`, etwa durch einen
  Mutating Webhook), gilt die Engine als ausgefallen.

### 5.3 Query-Zeitlimit

`limits.queryTimeout` (Default `0s`, aus) begrenzt, wie lange eine Query laufen darf. `profiles.<name>.queryTimeout`
und `overrides[].queryTimeout` ersetzen den Wert: Es gilt der erste passende Override, wenn er einen Wert setzt, sonst
das Profil, sonst `limits.queryTimeout`; `0s` schaltet das Limit ab. Das Limit ist eine Policy, die der Betreiber
einschaltet, kein Transport-Timeout: PREPARE, FETCH und SEND_DATA bleiben ohne eigene Deadline. Ohne Limit verfolgt
das Gateway keine Queries.

* **Was zählt:** von der Weiterleitung des `PREPARE_REQUEST` bis zum Ende der Query. Die Zeit, die der Client zwischen
  FETCHes oder Uploads verbringt, zählt mit. Auch Katalog-Queries, `BEGIN TRANSACTION` und DDL zählen; der
  DuckDB-Client schickt sie mit `query_uuid {0,0}`, und die `query_uuid` wählt der Client. `COMMIT`, `END`,
  `ROLLBACK` und `ABORT` (auch mit `WORK` oder `TRANSACTION`) haben kein Limit: DuckDB unterbricht keinen Commit, die
  Engine meldete einen abgebrochenen `COMMIT` als unterbrochen, obwohl er geschrieben hatte. Schreibende
  Anweisungen und Anweisungen, die er ganz zur Engine schiebt, schickt der DuckDB-Client in
  `BEGIN TRANSACTION … COMMIT`; `remote.query(…)` und Scans von Remote-Tabellen in lokalen Queries laufen im
  Autocommit (im Audit-Log mit DuckDB 2.0 geprüft).
* **Ende einer Query:** Das Gateway verfolgt die Queries einer Session über ihre `query_uuid` und glaubt nur Antworten
  der Engine. Eine Query endet, wenn
  * ihr PREPARE mit einem Fehler beantwortet wird;
  * ein PREPARE der Session ein Ergebnis bekommt, das das Gateway erst weiterleitete, nachdem das PREPARE der Query
    beantwortet war (die Engine hat die Query damit ersetzt);
  * ein FETCH, den das Gateway nach der Antwort auf ihr PREPARE weiterleitete, die abschließende `FETCH_RESPONSE`
    ohne Chunks bekommt (das Ergebnis ist vollständig) oder, wenn die Engine den FETCH sicher dekodiert hat, einen
    Fehler;
  * ein CANCEL des Clients für sie (oder für die laufende Query) gelingt, das nach der Antwort auf ihr PREPARE kam;
  * die Session schließt und das Gateway mit ihren Queries fertig ist (siehe „Schließen der Session“).

  Antworten auf Requests, die das Gateway weiterleitete, während das PREPARE noch wartete, beenden nichts: Die
  Engine hatte die Query da vielleicht noch nicht zu ihrer Anweisung gemacht und antwortete über die Anweisung davor.
  Geht der Client, nachdem er ein PREPARE ganz geschickt hat, wartet das Gateway trotzdem auf die Antwort der Engine,
  bis sie kommt oder das Limit die Query abbricht: Die Engine führt die Query ohnehin aus, und erst ihre Antwort zeigt,
  ob sie vorbei ist. Ohne frische Lease (siehe „Neustart und Failover“) lässt es ein solches PREPARE am Limit los; die
  Query bekommt dann vorsorglich ein CANCEL, sobald die Lease wieder frisch ist. Ein FETCH für eine `query_uuid`, die
  das Gateway nicht kennt (die Engine hatte sie nie, oder die Query ist vorbei, etwa ein später Read-Ahead nach der
  letzten Antwort), startet nichts. Die Engine bekommt einen Request aber erst, wenn er ganz angekommen ist, und
  bedient dann die Anweisung, die die Verbindung gerade hat: Ein FETCH oder Upload, für den das Gateway beim
  Weiterleiten keine Query mit Limit kennt (sein Body kann langsam kommen), zählt deshalb als Request der ersten
  Query, die das Gateway danach zu verfolgen beginnt und die er bedienen kann (ein FETCH eine mit seiner
  `query_uuid`, ein Upload jede mit Limit). Ebenso zählen die Requests einer Query, die endet oder die das Gateway
  vergisst (siehe „Speicher“), während sie unterwegs sind, für die neueste Query, die sie bedienen können, und gibt
  es keine, für die nächste, die beginnt. Hat diese Query ihr Limit schon überschritten, ohne dass ein Request auf
  sie wartete, bricht das Gateway sie sofort ab wie beim nächsten Request für sie; ist es mit ihr am Limit schon
  fertig, bricht es den Request ab und beantwortet ihn mit dem Fehler des Zeitlimits. `COMMIT` und `ROLLBACK` beanspruchen keinen FETCH und keinen Upload, auch keinen FETCH
  mit ihrer `query_uuid`: Sie haben keine Uhr, die ihn begrenzen könnte. Antworten auf solche Requests beenden nichts.
  Ein Client kann die Uhr einer laufenden Query so nicht anhalten, auch nicht mit einem PREPARE derselben
  `query_uuid`, das die Engine ablehnt oder das eine frühere Query ersetzt, mit einem `COMMIT`, dessen Body er
  zurückhält, mit vielen PREPAREs, die er nicht abwartet (siehe „Speicher“), oder indem er seine Session schließt
  (siehe „Schließen der Session“). Nur wenn sich PREPAREs einer Session überlappen (ein Client schickt eines, bevor
  das vorige beantwortet ist; der DuckDB-Client tut das nie), weiß das Gateway nicht, welches die Engine zuletzt zu
  ihrer Anweisung machte. Einen FETCH oder Upload zählt es dann vielleicht für eine andere Query der Session, die er
  bedienen kann; er läuft höchstens, bis das Gateway die neueste von ihnen an ihrem Limit abbricht.
* **Durchsetzung:** ein Timer pro Query. Läuft er ab, während ein Request der Query auf die Engine wartet (oder ihr
  PREPARE ohne Antwort blieb, obwohl die Engine es ganz hatte: nach einer Störung zwischen Gateway und Engine, oder
  das Gateway ließ es ohne frische Lease los), bricht das Gateway sie sofort ab. Sonst bricht es sie beim nächsten
  FETCH oder Upload für sie ab: Ob ein Client mit einer Query fertig ist, sieht das Gateway nicht. Eine
  `PREPARE_RESPONSE` kann das ganze Ergebnis enthalten (`needs_more_fetch` steht hinter den Spaltentypen, die das
  Gateway nicht dekodiert), ein INSERT aus dem Client ist nach dem FETCH seiner Zeilenzahl fertig, ein Scan mit
  `LIMIT` hört früher auf zu lesen. Solche Queries bekommen am Limit kein CANCEL und zählen nicht als Timeout; das
  nächste PREPARE der Session ersetzt sie auf der Engine, spätestens das Ende der Session beendet sie.
  * Bis dahin kann die Engine an einer beantworteten Query weiterrechnen, auch wenn kein Request auf sie wartet: Sie
    führt die Anweisung in einem eigenen Thread aus. Mit `inline_rows 0` beantwortet sie das PREPARE schon nach dem
    Planen, und von einem PREPARE mit mehreren Anweisungen laufen die späteren erst nach der Antwort, die das Ergebnis
    der ersten bringt (mit DuckDB 2.0 lief so ein `CREATE TABLE … AS` bei einem Limit von 3 s rund 15 s lang und
    committete). Ein Client, der sein Ergebnis abholt, bleibt unter der Uhr: Seine FETCHes warten auf das Ende aller
    Anweisungen (mit dem DuckDB-2.0-Client geprüft: `remote.query('SELECT * FROM range(30000); CREATE TABLE … AS …')`
    bekam nach 3 s den Fehler, die Tabelle entstand nicht).
  * Holt ein Client eine Query erst nach ihrem Limit ab, bekommt er den Fehler des Zeitlimits auch dann, wenn die
    Engine sie inzwischen beendet hatte, und das Gateway zählt den Abbruch als `cancelled`: Es sieht nicht, ob sie noch
    lief.
  * Eine harte Grenze, die kein Client umgehen kann, setzt die Engine selbst: `SET GLOBAL max_execution_time = <ms>`
    im `initSQL` des Profils, danach `SET lock_configuration = true`. Die Engine bricht dann jede Anweisung nach dieser
    Zeit ab („Query exceeded maximum execution time“), auch eine beantwortete, und Sessions können den Wert nicht mehr
    ändern (mit DuckDB 2.0 geprüft). Über `settings` gesetzt, gilt `max_execution_time` nur für die Verbindung des
    Init-SQL, nicht für die Sessions. Mit `catalogViews` gehört `lock_configuration` ins `postStartSQL`
    ([deploy/kubernetes/README.md](../deploy/kubernetes/README.md#ungelöste-tabellen-als-views-catalogviews)).
* **Abbruch:** Das Gateway sendet `CANCEL` mit der `query_uuid`. Die Engine bricht die Query ab und beantwortet die
  Requests, die auf sie warten (PREPARE, FETCH-Long-Polls), mit einem `INTERRUPT`-Fehler, Uploads mit einem Fehler.
  Das Gateway ersetzt diese Fehler durch seinen eigenen, wie jeden Fehler mit HTTP 200 als `ERROR_RESPONSE` (Typ
  `INTERRUPT`, ohne `must_invalidate`):
  `quackmux: the query ran longer than its time limit of 30m0s (profiles.adhoc.queryTimeout) and was cancelled`.
  Spätere FETCHes und Uploads der Query beantwortet es, ohne die Engine zu fragen. Erfolgreiche Antworten ersetzt es
  nie: Eine Query, die gerade noch fertig wurde, liefert ihr Ergebnis.
  * Ein PREPARE, dessen Body die Engine noch nicht ganz hat (der Client schickt ihn langsam oder in Chunks), schneidet
    das Gateway ab; die Engine bekommt die Nachricht nie vollständig und führt sie nicht aus.
  * Hat die Engine ein PREPARE ganz, aber noch nicht zur Anweisung der Verbindung gemacht (sie autorisiert es noch),
    lehnt sie ein CANCEL mit dessen `query_uuid` ab, und ein CANCEL mit `{0,0}` oder der `query_uuid` der Anweisung
    davor trifft diese. Das Gateway wiederholt das CANCEL deshalb bis zu 5 s lang, bis das PREPARE beantwortet ist.
  * `{0,0}` bricht ab, was gerade läuft: Das Gateway schickt es nur, wenn danach kein PREPARE der Session mehr kam.
  * Bestätigt die Engine das CANCEL nicht, beantwortet das Gateway die wartenden Requests selbst und sagt, dass die
    Query weiterlaufen kann: `quackmux: the query ran longer than its time limit of 30m0s
    (profiles.adhoc.queryTimeout); the gateway could not cancel it on the engine, so it may still be running`.
  * Weitere PREPAREs der Session warten, bis das Gateway mit der Query fertig ist; sonst könnte ein CANCEL die nächste
    Query treffen.
* **Folgen für den Client:** Die Session bleibt nutzbar, die nächste Query läuft. In einer offenen Transaktion bricht
  der Abbruch die Transaktion ab („Current transaction is aborted (please ROLLBACK)“), wie jeder Abbruch; der
  DuckDB-Client rollt sie dann zurück (ein abgebrochenes `CREATE TABLE remote.t AS …` hinterlässt keine Tabelle).
  Eine Anweisung im Autocommit, die beim Abbruch schon committet, schreibt trotzdem (DuckDB unterbricht keinen
  Commit), der Client bekommt aber den Fehler. Schreibende Anweisungen des DuckDB-Clients committen erst mit dem
  `COMMIT`, das kein Limit hat; im Autocommit schreibt nur, wer etwa über `remote.query(…)` schreibt.
* **Schließen der Session:** Der Quack-Server lässt die Requests einer Verbindung, die schon laufen, nach einem
  `DISCONNECT` zu Ende laufen, und ihre Anweisung läuft mit ihnen weiter; ein CANCEL erreicht sie danach nicht mehr (mit
  DuckDB 2.0 lieferte eine Query mit Limit 3 s so nach 14 s ihr Ergebnis). Das Gateway beantwortet das `DISCONNECT` des
  Clients wie immer sofort. Kann das Limit aber noch eine Query der Session abbrechen müssen (ein Request einer Query
  mit Limit wartet auf die Engine, ihr PREPARE blieb ohne Antwort, obwohl die Engine es ganz hatte, oder ein Abbruch
  läuft), verfolgt das Gateway die Queries weiter und schickt das `DISCONNECT` erst an die Engine, wenn es mit ihnen
  fertig ist, spätestens also, wenn es sie an ihrem Limit abgebrochen hat: Die Uhren laufen weiter, das Limit bricht
  ab wie in einer offenen Session, das Gateway hält die Lease der Verbindung am Leben, und die Session bleibt so lange
  geschlossen, auch über die TTL ihres Tombstones hinaus. Das gilt
  für jedes Schließen, nach dem die Engine ein `DISCONNECT` bekommt (Client, `idleTimeout`, Heartbeat-Lease,
  `maxLifetime`, Drain, Admin); ein Schließen, das abbricht (Drain, Admin), schickt sein CANCEL sofort. Requests der
  Session, die angekommen, aber noch nicht weitergeleitet waren (ein PREPARE hinter einem laufenden Abbruch, ein FETCH,
  dessen Body noch kam), beantwortet das Gateway mit dem Grund des Schließens, statt sie weiterzuleiten
  (`outcome="session_closed"`): Sie könnten eine Query sonst über das `DISCONNECT` hinaus am Laufen halten. Hat die
  Engine die Verbindung nicht mehr (die Engine ist weg, oder sie kennt die Verbindung nicht mehr), vergisst das Gateway
  die Queries sofort; ein PREPARE, dessen Client gegangen ist, endet dann mit ihm.
* **Neustart und Failover:** Die Queries leben nur im Speicher des Gateways. In einer übernommenen Session startet
  ein FETCH für eine Query, die das Gateway nicht kennt (begonnen vor dem Neustart), ihr Limit ab da, bis die Engine
  zeigt, was sie ausführt (ein PREPARE-Ergebnis, ein Batch, ein gelungenes CANCEL). Die versiegelte ID enthält die
  Gruppen nicht: Für übernommene Sessions nimmt das Gateway sie bei `auth.mode` `static` aus der aktuellen
  Benutzerdatei und bei `none` aus `auth.none.defaultGroups`. Bei `jwt` kennt es sie nicht, dort gelten nur Overrides
  mit `users`; `quackmux validate` warnt vor Overrides nach Gruppen, die das Limit bestimmen. Mit Leader-Election
  bricht nur ein Prozess mit frischer Lease Queries ab (wie Reaper und Reconciler, Abschnitt 6). Ausnahme ist der
  Drain eines Leaders nach seiner Übergabe: Er bricht Queries seiner Sessions weiter über ihre eigene, von
  `{0,0}` verschiedene `query_uuid` ab, denn die Engine beendet dann nur diese Anweisung, nie eine des
  Nachfolgers (`proxy.Options.DrainFence`, siehe „Laufende Requests beim Shutdown“).
* **Herunterfahren:** `AbortQueries` beantwortet auch ein PREPARE, das noch auf ein CANCEL wartet („the gateway is
  shutting down; the query did not run“). Ein `DISCONNECT`, das noch auf das Limit wartet, schickt das Gateway beim
  Herunterfahren sofort.
* **Speicher:** pro Session mit Limit ein Eintrag mit ihren offenen Queries, höchstens 64, und den FETCHes und
  Uploads, die gerade unterwegs sind, ohne dass eine Query sie beansprucht. Eine Query, die die Engine noch ausführen
  kann, vergisst das Gateway nie, sonst könnte ein Client ihre Uhr anhalten. Bei 64 vergisst es nur Queries, deren
  Abbruch die Engine bestätigt hat; reicht das nicht, beantwortet es ein weiteres PREPARE (und in einer übernommenen
  Session einen FETCH, der eine Query übernähme) selbst mit einem Fehler, ohne es weiterzuleiten
  (`outcome="too_many_queries"`): `quackmux: the session has 64 queries that are not over, the most the gateway
  follows; it did not forward this request. Cancel those queries or reconnect.` Queries, deren Abbruch scheiterte,
  zählen nicht mit: Das Gateway kann für sie nichts mehr tun und behält von ihnen nur die neuesten 64, um ihre späteren
  Requests selbst zu beantworten. Ein DuckDB-Client hat nie so viele offene Queries; ein CANCEL des Clients beendet die
  beantworteten und schafft wieder Platz, die übrigen enden mit der Antwort auf ihr PREPARE oder mit ihrem Limit. Ein
  Timer je Query mit Limit. Der Eintrag verschwindet, sobald die letzte Query endet oder die Session geschlossen und das
  Gateway mit ihren Queries fertig ist.
* **Beobachtung:** `quackmux_query_timeouts_total{profile,result}` (`cancelled`: die Engine hat den Abbruch bestätigt,
  oder die Query hatte sie nie vollständig erreicht; `failed`: das Gateway konnte sie nicht abbrechen, sie kann
  weiterlaufen), Requests mit `outcome="query_timeout"`, die Log-Zeile `query cancelled at its time limit` und mit
  `audit.enabled` die Audit-Zeile `query timeout` (Benutzer, Session, Engine, `queryUuid`, `clientQueryId`, Limit,
  Quelle, Dauer, Ergebnis des CANCEL). Nicht dazu zählen ein CANCEL, das nur vorsorglich ist (das PREPARE blieb ohne
  Antwort, und kein Request der Query wartet: Der Client bekam schon einen Fehler oder ist gegangen; Debug-Log
  `query time limit reached by a query whose PREPARE got no answer`), und eines, das die Engine ablehnt, weil sie die
  Verbindung der Session nicht mehr kennt: Die Query endete mit ihr.

DuckDB 2.0 schiebt Aggregate über `remote.query(…)` oft mit zur Engine, und viele lange Queries liefern ihr erstes
Batch spät (Batches bis 32 MiB). Das Limit trifft sie dann schon während des PREPARE. Muss der Client die Zeilen selbst
holen, trifft es seine wartenden FETCHes; bis der Client danach seine Read-Aheads abgewickelt hat, können Sekunden
vergehen. Bei einem Upload trifft es den nächsten SEND_DATA.

## 6. Neustart und Hochverfügbarkeit

* **Engine-Discovery:** Beim Start listet das Gateway alle Pods mit `app.kubernetes.io/managed-by=quackmux,
  quackmux.io/instance=<instance>`. Key, Profil und Spec-Hash rekonstruiert es aus Labels und Annotationen, das
  Token aus dem Pod-Secret.
* **Session-Adoption:** Die Clients senden spätestens nach `timeout/3 · 1,2` einen Heartbeat. Die versiegelte ID
  enthält alles, um die Session neu anzulegen; vorher bestätigt die Engine, dass sie die Verbindung noch hat
  (siehe 4.3). Während `engine.recoveryGrace` (Default `maxHeartbeatTimeout/2 + 30 s`) werden wiedergefundene
  Engines nicht als idle beendet. Findet das Gateway mehrere READY-Engines für denselben Key (eine Engine, die
  ihren Startup-Timeout verpasst hat, neben ihrem Ersatz), nimmt es für neue Sessions immer die älteste und
  drained die anderen.
* **Verwaiste Verbindungen** (`engine.closeOrphanedConnections`, Default an, außer beim `static`-Provider):
  Clients, die sterben, während kein Gateway läuft, werden nie adoptiert. Ihre Verbindung bliebe auf einer
  geteilten Engine bis zu deren Ende offen (der Server prüft Leases nur lazy, Abschnitt 1).
  * Direkt nach der Recovery listet das Gateway die Verbindungen jeder wiedergefundenen Engine der Share-Levels
    `USER`, `GROUP` und `SERVER`, die READY oder DRAINING ist (eine Engine, die beim Start nicht bereit ist oder
    erst danach auftaucht, prüft erst der nächste Neustart), über eine eigene Verbindung mit dem Engine-Token:
    `SELECT connection_id FROM quack_active_connections()`. Die Funktion listet auch die fragende Verbindung; die
    lässt das Gateway weg und schließt sie danach.
  * Dann wartet es `session.backendHeartbeatTimeout` plus `session.heartbeatGrace` nach der Uhr, so wie die Engines
    ihre Leases messen. Diese Lease verlangt das Gateway bei jedem Handshake mit einer Engine und erneuert sie nur
    für offene Sessions; danach ist die Lease jeder Verbindung abgelaufen, die nur der vorige Prozess am Leben hielt.
  * Jeder gelisteten Verbindung, die zu keiner offenen Session gehört, schickt es nun einen `HEARTBEAT`, und die
    Engine entscheidet: Eine Verbindung mit abgelaufener Lease entfernt sie mit „Connection heartbeat lease
    expired“ und bricht eine Query darauf ab (geprüft mit DuckDB 2.0.0), eine mit laufender Lease verlängert sie.
    `DISCONNECT` schickt das Gateway nicht.
  * Eine Verbindung mit abgelaufener Lease kann niemand mehr benutzen: Jede weitere Nachricht für sie bekommt
    dieselbe Antwort, auch die Adoption eines Clients, der spät zurückkommt („the engine no longer knows this
    connection“). Das Aufräumen nimmt also keinem Client eine Verbindung, die er noch benutzen könnte, gleich was
    ihn fernhielt (ein verlorener Node, an dessen toter TCP-Verbindung der Heartbeat bis zum TCP-Abbruch hängt, ein
    eingefrorener Leader, eine Partition), und braucht weder Markierungen noch Tombstones gegen das Rennen mit
    einer Adoption. Verbindungen, die andere am Leben halten (ein zweites Gateway, ein Client, der die Engine
    direkt erreicht), verlängert es nur. Der Preis: Verwaiste Verbindungen bleiben bis zum Ablauf ihrer Lease, mit
    den Defaults gut eine Stunde. Eine kürzere Frist, etwa ein Heartbeat-Intervall der Clients, hätte Clients
    getroffen, die länger als eine TCP-Abbruchzeit hängen.
  * Nur Verbindungen der ersten Liste sind Kandidaten: Was dieser Prozess danach anlegt, gehört zu eigenen Sessions
    oder zu gescheiterten Handshakes (die er selbst schließt).
  * Eine `CONNECTION`-Engine endet mit ihrer Session, ohne adoptierte Session nach `recoveryGrace`. Mit HA
    schickt nur ein Leader mit frischer Lease die Heartbeats (`ha.Elector.Fresh`). Engines des `static`-Providers
    räumt das Gateway nur mit `engine.closeOrphanedConnections: true` auf: Sie gehören nicht ihm.
* **HA (optional, `ha.enabled`):** Mehrere Replikas machen Leader-Election über eine Kubernetes-`Lease`. Alle
  gesunden Replikas sind `ready`, Quack-Traffic bekommt nur der Leader:
  * Sobald er bedienen kann (frische Lease, Engine-Registry synchronisiert), setzt er an seinem Pod das Label
    `quackmux.io/leader=true` und die Löschkosten `controller.kubernetes.io/pod-deletion-cost: "100"`. Der
    Service des HA-Overlays wählt das Label zusätzlich aus; beim Herunterskalieren (Rollout) entfernt Kubernetes
    wegen der Löschkosten zuerst die Follower.
  * Ein Follower ist ready, sobald er sofort übernehmen könnte: Er bewirbt sich um die Lease, eine Anfrage an die
    Lease ist gelungen (die letzte höchstens `2 × ha.leaseDuration` her), und die API hat bestätigt, dass sein Pod
    das Label nicht trägt (ein Label eines früheren Containers entfernt er beim Start). Ein Leader ist erst ready,
    wenn er bedient: Solange er die Lease verlängert, kann niemand sonst übernehmen; ein Leader, der nicht in den
    Dienst findet (etwa ohne Rechte auf die Engine-Pods), fällt so auf. Ein Pod, der das Label trägt, aber nicht
    bedient, ist nie ready, und der Service routet nur auf bereite Pods: Das Label lenkt, die Readiness sichert
    ab. Die einzige Ausnahme ist ein Leader, der übergibt (siehe „Geordnete Übergabe“). Die Readiness des Leaders
    hängt nie an Label-Patches.
  * Requests, die trotzdem bei einer Replika ankommen, die nicht bedient (ein Follower, ein Leader, der startet,
    zurücktritt oder übergibt), führt sie nicht aus. Sie hält sie an, bis eine Replika bedient, höchstens
    `ha.handoverTimeout`, und leitet sie dann an diese weiter (siehe „Weiterleiten“) oder bedient sie selbst, wenn
    sie es inzwischen ist. Ein Follower warnt dabei höchstens einmal pro Minute: Jeder Service mit Quack-Traffic
    sollte das Label auswählen, sonst kostet jeder Request einen zusätzlichen Weg. Bedient binnen
    `ha.handoverTimeout` keine Replika, bekommt der Request HTTP 200 und `ERROR_RESPONSE` „quackmux: gateway is
    not ready: <Grund>; no gateway served within ha.handoverTimeout“ (`outcome="held_timeout"`); er lief nicht.
    Nur ein Request, der schon weitergeleitet wurde, bekommt sofort „quackmux: gateway is not ready: <Grund>“
    mit dem Kopf `X-Quackmux-Not-Ready: 1` (`not_leader` auf einem Follower, sonst `not_ready`), ohne dass sein
    Body gelesen wird; die weiterleitende Replika versucht es dann erneut. Trägt er einen gültigen Relay-Kopf,
    warnt ein Follower dabei nicht (nur eine Debug-Zeile): Ihn schickte eine Replika, die ihn noch für den Leader
    hielt (ein Leaderwechsel), kein Service, der das Label nicht auswählt.
  * Übernimmt ein Leader eine abgelaufene Lease, entfernt er das Label vom Pod des vorigen Halters
    (`Elector.Displaced`): Dessen Node kann weg sein, und der Pod gilt dann noch bis zu 50 s als ready
    (`node-monitor-grace-period` des Node-Controllers). Er tut das erst, wenn er selbst bedient, sein eigenes
    Label bestätigt ist und sein Pod laut API Ready ist (`Labeler.RemoveStale` wartet auf `Labeler.Present`
    und liest dann den eigenen Pod alle 500 ms) – dasselbe, was der übergebende Leader von seinem Nachfolger
    verlangt (`PeerFinder`). Ein neuer Leader meldet sich nämlich nicht ready, solange seine Engine-Registry
    synchronisiert, und das Kubelet merkt erst bei der nächsten Probe, dass er bedient. Der vorige Halter kann
    auch ein Leader sein, der übergibt und dessen Freigabe der Lease nicht ankam (API-Server langsam): Sein
    terminierender Pod ist bis dahin der Endpoint, auf den der Service zurückfällt (siehe „Geordnete
    Übergabe“), und ohne sein Label hätte der Service, bis der neue Leader gelabelt und ready ist, gar keinen.
  * Das Gateway muss dafür als Pod laufen und dessen Namen und Namespace kennen (`POD_NAME`, `POD_NAMESPACE` aus
    der Downward-API); sonst, oder wenn es seinen Pod nicht patchen darf, startet es mit `ha.enabled` nicht.
    Ebenso wenig, wenn die API (per SelfSubjectAccessReview) verneint, dass es die Lease lesen und ändern, sie
    anlegen (nur solange es sie nicht gibt) und die Engine-Pods auflisten und beobachten darf: Ohne das könnte es
    nie bedienen. Ein Rollout mit fehlenden Rechten oder falschem Namespace bleibt so stehen, statt die alten
    Pods zu ersetzen. Kann die API nicht antworten, startet es mit einer Warnung.
  * Verliert der Leader die Lease, beendet sich der Prozess („lost leadership“) und startet als Follower neu.
    Der neue Leader übernimmt per Discovery und Adoption. Die Sessions überleben. Anders als bei der geordneten
    Übergabe hält der alte Prozess dabei weder Label noch Readiness: Nur ein geordnetes Herunterfahren (Signal)
    eines Leaders, der gerade bedient, setzt das Halten (`readiness.holdsOn`). Er bleibt also „shutting down“,
    und sein Label geht sofort; Requests, die ihn noch erreichen, hält der Proxy trotzdem bis
    `ha.handoverTimeout` an und leitet sie an den Nachfolger weiter.
* **Veralteter Leader:** Friert der Leader ein (gestoppter Container oder VM, hängender Node), verlängert er die
  Lease nicht mehr, und der Follower übernimmt nach `ha.leaseDuration`. Wacht der alte Prozess wieder auf, hält
  er sich bis zur nächsten Prüfung seines Watchdogs (jede Sekunde) noch für den Leader. Seine Sessions sehen für
  ihn abgelaufen aus, weil ihre Heartbeats beim neuen Leader angekommen sind. Ohne Schutz schickte er der Engine
  `DISCONNECT` für Verbindungen, die der neue Leader bedient. Deshalb handeln Session-Reaper und
  Engine-Reconciler nur mit frischer Lease, also wenn die letzte Verlängerung höchstens `ha.renewDeadline`
  zurückliegt (`ha.Elector.Fresh`). Eine andere Replika kann die Lease frühestens `ha.leaseDuration` nach der
  letzten Verlängerung übernehmen. Nach einer Pause des Prozesses überspringt der Reaper außerdem eine Runde,
  auch ohne HA, damit liegen gebliebene Heartbeats zuerst verarbeitet werden. Gefunden mit
  `test/e2e/kind/ha.sh`, Szenario h3. Ein aufgeweckter Leader gibt außerdem keine Lease frei, die er nicht mehr
  hält: client-go (v0.37) entscheidet beim Freigeben nach dem zuletzt beobachteten Stand und hätte die Lease
  des neuen Leaders geleert. Der Lock-Wrapper schreibt eine Freigabe nur, wenn die gerade gelesene Lease uns
  gehört. Auf dem master von client-go ist das behoben, in den Release-Zweigen bis 1.37 nicht
  ([Upstream-Bericht](upstream/client-go-leaderelection-release.md)). Dieselbe Frische gilt für den Proxy und das Label: Ohne frische Lease führt ein Leader keine Requests
  aus (er hält sie an und leitet sie an den neuen Leader weiter) und setzt sein Label nicht (wieder); geprüft wird
  direkt vor jedem Patch. Ready meldet er sich erst wieder
  nach dem Neustart als Follower (`Elector.SteppingDown`), damit ihn das PodDisruptionBudget nicht als Standby
  zählt. Das gilt auch, während er sich beendet („lost leadership“, oder ein Signal in dieser Zeit): Er hält
  dabei weder Label noch Readiness (er bedient nicht, `readiness.holdsOn`), wartet aber bis
  `ha.handoverTimeout` auf den neuen Leader und leitet weiter, was ihn erreicht; der bedient dann meist schon.
* **Geordnete Übergabe (make-before-break):** Ein Leader, der bedient, nimmt sich beim Herunterfahren (Signal)
  erst aus dem Dienst, wenn ein Nachfolger bedient (`cmd/quackmux/handover.go`):
  1. *Halten:* Sein Pod behält das Label und bleibt ready. Kubernetes führt den Pod, sobald er beendet wird, in
     der EndpointSlice als `ready=false, serving=true`; kube-proxy ab Kubernetes 1.28 routet auf solche
     Endpoints, solange kein Endpoint des Service ready ist (Fallback auf „terminating endpoints“). Clients
     erreichen ihn also weiter, über den Service und über ihre Keep-Alive-Verbindungen. Er führt nichts Neues
     aus, sondern hält ihre Requests an (siehe oben) und beantwortet nur `HEARTBEAT` und `DISCONNECT` seiner
     eigenen Sessions selbst, und das nur, solange keine andere Replika bedient (danach leitet er auch sie
     weiter, siehe „Weiterleiten“).
  2. *Lease freigeben:* Sofort, er wartet höchstens `ha.renewDeadline + 1 s` auf die Freigabe und nie länger
     als `ha.handoverTimeout` ab dem Beginn des Shutdowns (client-go gibt im Hintergrund weiter frei; danach ist
     auch das Warten auf den Nachfolger vorbei). Ein Follower, der schon wartet, bewirbt sich binnen
     `2,2 × ha.retryPeriod` (Jitter von client-go) und übernimmt. Ein frisch gestarteter Prozess bewirbt sich
     erst nach `3 × ha.retryPeriod` und ist erst dann ready; ein Rollout entfernt den alten Leader also erst, wenn
     seine Ersatz-Pods bereit sind. Damit eine Übergabe in `ha.handoverTimeout` passt, sollte es mindestens
     `2,2 × ha.retryPeriod` + 3 s betragen (Übernahme plus Start des Nachfolgers); `quackmux validate` warnt
     darunter (`Config.Warnings`). Wegen der Obergrenze von 30 s passt ein `ha.retryPeriod` über etwa 12 s nie.
  3. *Auf den Nachfolger warten:* Nachfolger ist der Halter der Lease (nicht er selbst), dessen Pod das Label
     trägt, ready ist, keinen `deletionTimestamp` hat und eine Pod-IP hat (`ha.PeerFinder`, fragt die Lease alle
     250 ms). Sobald es ihn gibt, leitet der alte Leader die gehaltenen Requests an `<Pod-IP>:<Port von
     server.listen>` weiter. Gibt es ihn nicht binnen `ha.handoverTimeout` (Default 20 s, gezählt ab dem Beginn
     des Shutdowns), gibt der alte Leader auf: Er lehnt die gehaltenen Requests ab („…; no gateway served
     within ha.handoverTimeout“) und loggt „no other gateway serves within ha.handoverTimeout“; bis ein Gateway
     bedient, bekommen Clients Fehler.
  4. *Abmelden:* Er schaltet Keep-Alive ab (ruhende Verbindungen schließen sofort, aktive nach ihrer Antwort;
     ihre Clients verbinden sich über den Service neu, zum Nachfolger), beendet das Halten und entfernt sein
     Label (höchstens 2 s; misslingt das, nimmt die Readiness-Probe den Pod aus dem Service).
  5. *Nachlauf:* Bis kube-proxy die Regeln erneuert hat (`minSyncPeriod` 1 s), leitet er neue Verbindungen
     noch zum alten Pod. Der hält seinen Listener deshalb noch `ha.deregistrationDelay` (Default 3 s, `0s`
     schaltet ab) nach dem Entfernen des Labels offen und leitet ihre Requests weiter (ohne Nachfolger: lehnt
     sie mit einem Fehler ab); ein beendeter Pod ließe sie bis zum Timeout des Verbindungsaufbaus hängen (in
     kind gemessen; ein hängender Heartbeat blockiert das `DETACH` des Clients).

  Erst danach schließt er den Listener, und der Drain beginnt (`server.drainTimeout` zählt ab dann). Ein
  Follower hält beim Herunterfahren nichts: Er beendet seine Bewerbung und schließt den Listener sofort.
  Ergebnis: Bei einem Rollout, einer Evakuierung oder einem Löschen des Leader-Pods gibt es keinen Moment, in
  dem kein Endpoint des Service bedient oder weiterleitet; Clients merken nur eine Verzögerung bis zur Übernahme.
  Voraussetzung ist der Fallback von kube-proxy (ab 1.28; das Overlay verlangt ohnehin 1.30). Ohne ihn, mit
  einem Ersatz für kube-proxy, der ihn nicht umsetzt, oder mit einem externen Load Balancer, der den Pod nach
  eigenen Health-Checks austrägt, fehlt zwischen Schritt 1 und der Übernahme ein bereiter Endpoint, und Clients
  sehen dort wie bis 0.2.x eine kurze Lücke. `ha.handoverTimeout` muss unter 30 s bleiben: Nach so langer Zeit
  geben Clients mit `ssl_fingerprint` einen Request auf (`http_timeout`, siehe
  [research-notes.md](research-notes.md)). `test/e2e/kind/ha.sh` prüft die Übergabe in kind: Reihenfolge im Log des alten Leaders, kein
  Moment ohne bedienenden Endpoint, keine fehlgeschlagene Query eines Clients unter Last (h2, h4, h5), eine
  lange Query und ein `ATTACH` während des Engine-Starts über die Übergabe hinweg (h7, h8).
* **Weiterleiten (Relay):** Eine Replika, die nicht bedient, leitet einen gehaltenen Request an die bedienende
  weiter (`internal/proxy/relay.go`). Er geht Byte für Byte als `POST /quack` über HTTP/1.1 an die Pod-IP, ohne
  Proxy, über einen eigenen Transport (höchstens `server.upstream.maxIdleConnsPerEngine` ruhende Verbindungen,
  Verbindungsaufbau `server.upstream.dialTimeout`). Die Antwort kommt unverändert zurück.
  * *Kopf:* `X-Quackmux-Relay: v1;ts=<Unix-Sekunden>;addr=<Client-Adresse, query-escaped>;mac=<base64url>`. Der
    MAC ist HMAC-SHA256 über Version, `ts`, Methode, Pfad und `addr`, jedes Feld mit seiner Länge (uvarint)
    davor. Der Schlüssel ist HKDF-SHA256 aus dem Session-Key (ohne Salt, Info `quackmux/relay-hmac/v1`,
    32 Byte); die prüfende Replika versucht den aktuellen Key und dann die aus
    `server.previousSessionKeyFiles`. Gilt der MAC und liegt `ts` höchstens 60 s neben der eigenen Uhr,
    übernimmt sie `addr` als Client-Adresse. Das wirkt nur auf die Zuordnung (Logs, Audit, Session-Record), nie
    auf Berechtigungen: Jeder Request authentifiziert sich wie direkt, über den Handshake oder die versiegelte
    Session-ID. Ein ungültiger Kopf wird ignoriert (Warnung höchstens einmal pro Minute, „ignoring an invalid
    X-Quackmux-Relay header“).
  * *Hop-Limit 1:* Ein Request mit dem Kopf, gültig oder nicht, wird nie noch einmal weitergeleitet. Erreicht er
    eine Replika, die nicht (mehr) bedient, antwortet sie sofort „gateway is not ready“ mit dem Kopf
    `X-Quackmux-Not-Ready: 1` (siehe oben), und die weiterleitende Replika fragt erneut, wer bedient. Ebenso
    antwortet eine Replika auf einen weitergeleiteten Handshake, dessen Engine noch startete, als ihre
    Leader-Rolle endete (`engine.ErrNotLeader`, `quackmux_connect_failures_total{reason="not_ready"}`): Die
    weiterleitende Replika hat ihn ganz im Speicher und schickt ihn an das Gateway, das danach bedient. Den Kopf
    eines Clients reicht sie nicht durch; außer `X-Quackmux-*` gehen nur `Origin` und `Content-Type` mit,
    `User-Agent` ist `quackmux`.
  * *Body:* Bis `server.upstream.maxBufferedRequestBytes` und solange `server.upstream.bufferBudgetBytes` (je
    Benutzer `maxBufferedBytesPerUser`) reicht, puffert die Replika den Body und kann ihn erneut senden; andere
    gehen gestreamt und höchstens einmal hinaus. Gestreamte Bodies und gepufferte über 1 MiB gehen mit `Expect:
    100-continue`: Eine Replika, die nicht bedient, antwortet „not ready“, ohne den Body zu lesen, und ein
    gestreamter Body bleibt so für den nächsten Versuch ungelesen (antwortet die Gegenseite nicht binnen 1 s, geht
    er trotzdem hinaus).
  * *Wiederholen:* Antwortet die Gegenseite mit dem Kopf `X-Quackmux-Not-Ready: 1` und einer ganzen
    `ERROR_RESPONSE` „quackmux: gateway is not ready…“, lief der Request dort nicht, und die Replika sendet ihn
    erneut. Nur der Kopf zählt als Zeichen, nicht der Text allein: Den Kopf setzt nur das Gateway selbst, wenn
    es einen Request nicht ausführt; die Köpfe der Antwort einer Engine reicht es nie durch, und aus einer
    Antwort, die sie an den Client weitergibt, entfernt die Replika ihn. Eine Fehlermeldung einer Engine, deren
    Text zufällig so beginnt, wird also nie wiederholt. Einen gestreamten Body sendet sie aber nur, wenn noch
    nichts davon hinausging, sonst bekommt der Client diese Antwort (`outcome="relay_failed"`). Ebenso nach
    einem Fehler, bevor ein Byte des Bodys hinausging (etwa beim Verbindungsaufbau). Sie versucht es bis zur
    Frist des Haltens (Beginn + `ha.handoverTimeout`), mit Backoff von 100 ms, verdoppelt bis 500 ms, und fragt
    jedes Mal neu, wer bedient; gibt die Übergabe vorher auf, endet auch das Weiterleiten. Bricht dagegen die
    Verbindung oder die Antwort ab, nachdem der Body hinausging, oder antwortet die Gegenseite mit einem anderen
    HTTP-Status als 200, sendet sie nichts erneut: Der Client bekommt einen Fehler, der sagt, ob der Request
    gelaufen sein kann („…; it may have run“, `relay_failed`). Ein `PREPARE`, das beim Abbruch der Queries im
    Drain noch weitergeleitet wartet, bekommt „the request was relayed to the serving gateway, cancelled, and
    may have run“. Ging nichts hinaus, lief der Request nicht: Bediente bis zur Frist keine Replika (kein
    Nachfolger, kein Verbindungsaufbau, nur „not ready“-Antworten) oder gab die Übergabe auf, bekommt der
    Client die Absage des Haltens (`held_timeout`). Scheiterte die Weiterleitung aus einem anderen Grund (ein
    falsches Zertifikat, der Shutdown), bekommt er „quackmux: gateway is not ready: <Grund>; relaying the
    request to the gateway that serves failed (<Fehler>); the request did not run, try again“
    (`outcome="relay_failed"`, `quackmux_hold_seconds{result="relay_failed"}`). Ein gehaltener Handshake, der
    so endet, zählt außerdem in `quackmux_connect_failures_total{reason="not_ready"}`.
  * *Selbst bedienen:* Beginnt die haltende Replika selbst zu bedienen (ein Follower, der übernimmt), während
    ein Request noch in der Weiterleitung wartet, bedient sie ihn selbst, wenn sie seinen Body gepuffert hat
    oder noch nichts davon gelesen hat; nur ein gestreamter Body, der schon zum Teil hinausging, bekommt die
    Absage.
  * *Eigene Sessions:* `HEARTBEAT` und `DISCONNECT` einer Session, die die Replika selbst bedient hat,
    beantwortet sie nur selbst, solange keine andere Replika bedient (der Client wartet auf das `DISCONNECT`
    seines `DETACH` nur 2 s). Bedient eine, leitet sie auch diese weiter: Der Nachfolger kann die Session
    schon übernommen haben (ein anderer Request von ihr ging bereits an ihn), und nur seine Kopie kann sie
    beenden. Bestätigt er ein weitergeleitetes `DISCONNECT`, schließt die Replika ihre Kopie ohne zweites
    `DISCONNECT` an die Engine; sonst (Fehler, keine vollständige Antwort) wie bei einer eigenen Antwort, mit
    `DISCONNECT`. Für den ganzen Weg hat sie 1 s ab Ankunft des Requests: Die Suche nach der Replika, die
    bedient (ohne frisches Ergebnis im Cache eine Anfrage an den API-Server), und jeder Versuch enden
    spätestens dann; eine Suche ohne Ergebnis zählt als „keine bedient“. Bleibt die Antwort bis dahin aus (ein
    Verbindungsaufbau, den eine NetworkPolicy verschluckt, ein Nachfolger, dessen Übernahme der Session auf die
    Engine wartet) oder scheitert ein Versuch, auch nachdem der Request hinausging, antwortet sie doch selbst:
    Beide dürfen zweimal laufen. Ein `DISCONNECT` beantwortet sie außerdem immer selbst, solange das
    Query-Zeitlimit noch eine Query der Session abbrechen muss, die sie weiterleitet (siehe „Schließen der
    Session“): Der Nachfolger kennt die Query nicht und schickte der Engine sein `DISCONNECT` sofort, danach
    liefe sie über ihr Limit hinaus. So wartet das `DISCONNECT` an die Engine, bis das Limit die Query anhand
    ihrer uuid abgebrochen hat, was die Replika auch im Drain noch tut. Eine Kopie der Session, die der
    Nachfolger schon übernommen hatte, endet in diesem Fall erst mit ihrer Heartbeat-Lease. Leitet sie ein
    `DISCONNECT` mit Query-Zeitlimit weiter, gibt sie, bis es durch ist, keinen Request der Session mehr an die
    Engine, den sie noch vor der Übergabe angenommen hat (etwa einen, dessen Body noch ankam): Er wartet und
    bekommt danach „quackmux: session closed: client disconnect. DETACH and ATTACH again to reconnect.“
    (`outcome="session_closed"`); sonst hätte er die Engine vor dem `DISCONNECT` des Nachfolgers erreichen und
    dort an seinem Limit vorbei weiterlaufen können. Bleibt die Session offen (der Client ging, bevor das
    `DISCONNECT` hinausging), geht der Request danach normal hinaus.
  * *TLS:* Mit `server.tls` spricht die Replika HTTPS zur Gegenseite und akzeptiert nur deren Blatt-Zertifikat,
    wenn es ihrem eigenen gleicht: dem beim Start geladenen oder dem aktuellen in ihrer Zertifikatsdatei (bei
    Abweichung höchstens alle 10 s neu gelesen). Hostname und CA prüft sie nicht, eine Pod-IP steht in keinem
    Zertifikat. Es gibt keinen Rückfall auf Klartext; bei Abweichung loggt sie „relaying to another gateway
    replica failed: it presents another TLS certificate than this replica“, und der Request gilt als nicht
    gesendet. Alle Replikas brauchen also dasselbe Zertifikat (dasselbe Secret).
  * *Sicherheit:* Der MAC hat keine Nonce und deckt den Body nicht: Wer einen weitergeleiteten Request im
    Pod-Netz mitschneidet, kann den Kopf binnen 60 s wiederverwenden und damit nur die geloggte Client-Adresse
    eines eigenen Requests fälschen. Ohne `server.tls` läuft die Weiterleitung, wie der Client-Traffic hinter
    einem TLS-terminierenden Load Balancer, im Klartext durch das Pod-Netz. Die Weiterleitung nutzt den
    Quack-Port, den die NetworkPolicy der Basis ohnehin für alle öffnet; einen eigenen Port gibt es nicht. Ein
    Request ohne gültige Session bindet eine Replika nur begrenzt: Ein Handshake wird erst ganz gelesen
    (höchstens `server.maxHandshakeBytes`, binnen `server.readHeaderTimeout`) und dann höchstens
    `ha.handoverTimeout` gehalten, eine ID, die kein Key öffnet, bekommt sofort „Invalid connection id“.
* **Laufende Requests beim Shutdown (Drain):** Das Gateway meldet sich ab, nimmt nichts Neues mehr an und wickelt
  zuerst alles Laufende ab; erst danach endet es. Nach dem Schließen des Listeners wartet es bis zu
  `server.drainTimeout` auf laufende Requests (Default 30 s, mit `ha.enabled` 9 min; der frühere Name
  `server.shutdownTimeout` gilt, wenn `drainTimeout` fehlt). Die Frist zählt ab dem Schließen, mit HA also erst
  nach Übergabe und `ha.deregistrationDelay`. Mit HA bedient währenddessen schon der Nachfolger. Ohne HA startet
  ein Rollout (`Recreate`) das neue Gateway erst danach, und jede Sekunde des Drains ist Ausfall.
  * Bei `drainTimeout − min(drainTimeout/4, 5 s)` nach dem Schließen beantwortet das Gateway Queries, die noch
    auf ihre Engine warten, mit einem Fehler („the gateway is shutting down; the query was cancelled and may not
    have run“) und bricht sie auf der Engine per CANCEL ab. Was am Ende der Frist noch läuft, bricht ab.
  * Grund: Ein Request, der beim Prozessende unbeantwortet bliebe, könnte libcurl erneut senden. Das tut libcurl
    nur auf einer wiederverwendeten Keep-Alive-Verbindung, die schließt, bevor ein Byte der Antwort ankam; dann
    schickt es denselben POST auf einer neuen Verbindung noch einmal, und mit HA erreicht der den Nachfolger: Die
    Query liefe ein zweites Mal. Auf einer frisch geöffneten Verbindung oder nach dem ersten Byte der Antwort
    wiederholt libcurl nichts, der Client bekommt einen Fehler. Ohne HA gibt es während des Drains kein Gateway,
    das eine Wiederholung annimmt.
  * Offene FETCHes und Uploads dürfen dagegen abbrechen: Wiederholt libcurl einen davon, liefert die Engine
    denselben Batch noch einmal bzw. verwirft doppelte Uploads; sonst bekommt der Client einen Fehler.
  * Das Query-Zeitlimit bricht auf einem Leader, der die Lease freigegeben hat, eine Query nur noch über ihre
    eigene `query_uuid` ab (`proxy.Options.DrainFence`): Das CANCEL geht an die Verbindung einer Session, deren
    Requests dieser Prozess noch weiterreicht, und die Engine beendet nur die Anweisung mit dieser uuid; eine
    Anweisung, die der Nachfolger inzwischen dort ausführt, trifft es nicht. Eine Query mit `query_uuid {0,0}`
    bräche alles ab, was auf der Verbindung läuft; sie bricht weiter nur ein Prozess mit frischer Lease ab
    (5.3), auf dem alten Leader läuft sie höchstens bis kurz vor Ende von `server.drainTimeout`.
  * Die Grace-Period des Pods muss `ha.handoverTimeout` + 2 s (Entfernen des Labels) + `ha.deregistrationDelay` +
    `server.drainTimeout` (ohne HA nur `server.drainTimeout`) mit Reserve abdecken (`Config.ShutdownBudget`); das
    Helm-Chart berechnet sie (Summe plus 15 s). Die Freigabe der Lease zählt zu `ha.handoverTimeout`, so dass
    `drainTimeout` und der Abbruch kurz davor immer innerhalb der Summe liegen. Der
    Cluster-Autoscaler beendet Pods auf einem Node, den er entfernt, nach höchstens 600 s
    (`--max-graceful-termination-sec`); `quackmux validate` warnt, wenn die Summe plus 10 s darüber liegt, und ohne
    HA bei einem Drain über einer Minute.
* **Hintergrundarbeit beim Shutdown:** Ohne HA ersetzt Kubernetes einen gelöschten oder evakuierten Pod sofort
  (`Recreate` gilt nur für Rollouts); ein neuer Prozess kann also schon bedienen, während der alte seine Requests
  auslaufen lässt. Sobald der Shutdown beginnt, schließt der Reaper deshalb keine Sessions mehr, der Reconciler
  beendet keine Engines, und das Gateway startet keine Engine und übernimmt keine aus dem Warm-Pool (derselbe
  Fence wie mit HA, dort `ha.Elector.Fresh`). Nur für Sessions mit laufenden Requests schickt der Reaper weiter
  Keep-Alives an die Engine, mit HA auch nach der Freigabe der Lease, damit ein langer Drain die Engine-Lease
  (`session.backendHeartbeatTimeout`) nicht verliert. Meldet die Engine eine Verbindung als verschwunden, endet
  die Session nur lokal, ohne `DISCONNECT`. Die Deadlines der Engines (`engine.gatewayTimeout`) erneuert ein
  Gateway ohne HA weiter: Das schiebt sie nur hinaus. Jeder Engine-Start prüft den Fence direkt vor dem Anlegen,
  nicht nur der persistenter Profile. Ein `ATTACH`, das beim Ende der Leader-Rolle noch auf den Start seiner
  Engine wartet, gibt das Warten auf (`engine.ErrNotLeader`); die Engine startet weiter, und der nächste Leader
  übernimmt sie. Ausnahme ist eine Engine mit `share_level=connection`, die dieser Handshake selbst gestartet
  oder aus dem Warm-Pool genommen hat und die sonst niemand nutzt: Sie gehört zu genau dieser Session-ID, und
  der nächste Leader öffnet für den Handshake eine eigene Session und damit eine eigene Engine. Das Gateway
  beendet sie deshalb (`quackmux_engines_terminated_total{reason="handover"}`), statt sie bis zum Idle-Reaper
  liegen zu lassen; Engines mit `user`, `group` oder `server` startet es weiter. Mit HA leitet das Gateway den
  Handshake, den es noch im Speicher hat, an den Nachfolger weiter (Frist `ha.handoverTimeout`). Nur wenn das
  nicht geht, bekommt der Client „could not provide an engine: this gateway is handing over to another gateway
  or shutting down; … try again shortly“.
* Das Gateway beendet beim eigenen Shutdown **keine** Engines.

## 7. Engines in Kubernetes

* Pod `quack-<level>-<owner>-<rand>` mit Container `engine` (Image und Pull-Policy aus dem Profil, sonst aus dem
  `podTemplate`, sonst `ghcr.io/lldeters/duckdb-engine:2.0.0-0.3.0` mit `IfNotPresent`, siehe `images/engine`). Der Entrypoint führt Settings und Init-SQL aus,
  startet `quack_serve` auf `0.0.0.0:9494` über Plain HTTP und führt dann das Post-Start-SQL aus. Das Token kommt
  aus der Umgebungsvariable `QUACK_TOKEN`.
* Token: 32 Zufallsbytes pro Engine, in einem Secret `<pod>-token`, zusammen mit Init- und Post-Start-SQL
  (Schlüssel `init.sql` und `post-start.sql`; ihre Hashes stehen als Annotationen am Pod und gehen in den
  Spec-Hash ein). Das Secret wird zuerst angelegt und danach per OwnerReference an den Pod gehängt, damit
  Kubernetes es per Garbage Collection mitlöscht. Verwaiste Secrets räumt der Reconciler ab.
* Readiness-Probe: `GET /` auf 9494. Der Quack-Server liefert dort sein Banner.
* Härtung:
  * Pod: `automountServiceAccountToken: false`, `runAsNonRoot`, `seccompProfile: RuntimeDefault`.
  * Container: alle Capabilities gedroppt, read-only Root-FS mit `emptyDir` für `/tmp`.
  * Netz: eine NetworkPolicy erlaubt Ingress auf 9494 nur vom Gateway.
  * SQL geteilter Engines (pro Profil, optional): das Autorisierungs-Makro des Images im `initSQL`,
    `enable_external_access = false` und `lock_configuration = true` im `postStartSQL`
    ([deploy/kubernetes/README.md](../deploy/kubernetes/README.md), „Gehärtete geteilte Engines“).
* Profile formen den Pod: Ressourcen, Env, NodeSelector, Tolerations, Affinity, ServiceAccount, PullSecrets,
  Labels und Annotationen. Optional dient ein komplettes `podTemplate` als Basis, das Gateway ergänzt seine
  Pflichtfelder. Ein PVC im Template mounten **alle** Engines des Profils (jeder Benutzer, jede Subdomain, Pool-
  und Ersatz-Engines); eine DuckDB-Datei darauf kann nur eine davon schreibend öffnen. Das taugt für read-only
  angehängte Daten.
* Persistente Profile (`persistence`) bekommen ein PersistentVolumeClaim pro Engine-Schlüssel, gemountet unter
  `/data` (Datenbank `/data/engine.duckdb`). Der Name `quackmux-data-<level>-<owner>-<subdomain>-<profil>-<hash>`
  hängt nur von Instanz und Schlüssel ab, ein Neustart findet die Claims also ohne Zustand wieder. Das Gateway
  legt den Claim vor dem Pod an (wie ein StatefulSet), ohne Owner-Reference, und löscht ihn nie von sich aus
  (Admin-API, Abschnitt 9). Einen Claim mit fremden Labels oder anderem Schlüssel mountet es nie, einen, der
  gerade gelöscht wird oder `Lost` ist, auch nicht. Der Manager hält höchstens eine Engine pro Schlüssel
  (Abschnitt 5.2); als GONE gilt eine Engine erst, wenn ihr Pod-Objekt gelöscht ist, also nach dem Stopp der
  Container und dem Aushängen der Volumes, und nie, solange ihr Launch noch läuft. Direkt vor dem Pod prüft der
  Provider in der API, dass kein anderer Pod des Schlüssels mit dem Claim existiert (auch keiner, den die Registry
  nicht kennt). Mit HA prüft er die Lease vor dem Request und noch einmal im Transport, unmittelbar bevor der
  Request gesendet wird: Das clientseitige Rate-Limit von client-go kann ihn sonst sekundenlang zurückhalten. Die
  Leader-Election hat einen eigenen Client mit eigenem Rate-Limit. ReadWriteOncePod (Default) lässt den Scheduler
  zusätzlich keinen zweiten Pod mit dem Claim einplanen; `spec.nodeName`, das den Scheduler umgeht, lehnt die
  Validierung ab, ebenso Mounts des Templates auf oder unter `mountPath`. Erzwungenes Löschen eines Pods, ein
  Node-Ausfall, ein eigener Scheduler ohne die ReadWriteOncePod-Prüfung und mit HA die Bearbeitungszeit eines
  schon gesendeten Requests sind die Grenzen (deploy/kubernetes/README.md, „Persistente Daten“). Andere Provider
  lehnen `persistence` ab.
* Gateway-Deadline (`engine.gatewayTimeout`): Engines enden auch, wenn kein Gateway mehr da ist (Deinstallation,
  0 Replikas, Crash-Schleife); sonst beendet sie niemand, und nach einer Deinstallation fehlen ihnen die
  NetworkPolicies. Beim Launch bekommt der Pod die Annotation `quackmux.io/gateway-deadline` (jetzt + Timeout,
  Unix-Sekunden), ein Downward-API-Volume darauf (als Verzeichnis `/var/run/quackmux/gateway`, nicht per `subPath`,
  damit der Kubelet die Datei nachführt) und `QUACKMUX_GATEWAY_DEADLINE_FILE`. Alles drei liegt außerhalb des
  Spec-Hashes: Eine Änderung des Timeouts ersetzt keine Engines. Der Provider verlängert in Runden (sofort nach dem
  Cache-Sync, dann alle Timeout/12, 1–10 min ab Rundenbeginn; dauert eine Runde länger, beginnt die nächste sofort
  mit einer Warnung; als Follower alle 15 s ein Versuch) die Deadline jedes Pods, der mit
  der Variable gestartet wurde, per Merge-Patch über einen eigenen Client (5 Requests/s, Burst 10) hinter der
  HA-Fence (Abschnitt 6). Mit Timeout 0 entfernt er die Annotation (Disarm), damit Abschalten nie Engines
  hinterlässt, die später stoppen. Abgelaufene Deadlines verlängert er nicht mehr: Die Engine stoppt bereits, und
  `resolve` meldet sie als FAILED; die Metrik zählt jede solche Engine einmal. Der Entrypoint des Images prüft die Datei alle 30 s mit Bash und stoppt wie bei
  `SIGTERM`; Engines brauchen dafür weder einen Netzweg zum Gateway noch Zugangsdaten. Grenzen: synchrone Uhren
  (das Gateway warnt bei mehr als 1 min Abweichung zur Uhr des API-Servers), und scheiternde Verlängerungen
  beenden Engines auch bei laufendem Gateway (Error-Log ab der halben Frist, aber erst ab der zweiten Runde eines
  Leaders, weil nach einem Ausfall des Gateways sonst jede Engine einen Error auslöste; Metriken
  `quackmux_engine_deadline_*`). Verworfen: OwnerReferences aufs Gateway-Deployment (Garbage Collection beim
  Uninstall, aber nicht bei 0 Replikas oder Crash-Schleife, und ein Löschen mit `--cascade=orphan` hebelt sie
  aus), Polling des Gateways per HTTP (bräuchte einen Netzweg von Engines zum Gateway, den die NetworkPolicy
  bewusst nicht erlaubt), eine Lease pro Engine (RBAC und Zugangsdaten in der Engine), ein lokaler Idle-Timeout
  der Engine (unterscheidet ein Gateway, dessen Sessions gerade nichts schicken, nicht von einem fehlenden) und
  `activeDeadlineSeconds` (nicht verlängerbar).
* Grace Period beim Löschen: `provider.kubernetes.deleteGracePeriod` (Default 30 s, mindestens 1 s). Das Gateway
  setzt `QUACKMUX_STOP_TIMEOUT` der Engine auf 5 s weniger (mindestens 1 s), damit der Entrypoint DuckDB samt
  Checkpoint stoppt, bevor das Kubelet den Container tötet.
* RBAC (Namespace-scoped):
  * pods: get, list, watch, create, delete, patch (mit HA auch das Leader-Label der Gateway-Pods)
  * secrets: get, list, create, delete, patch
  * persistentvolumeclaims: get, list, create, patch, delete (persistente Profile)
  * events: create
  * leases: für HA

Weitere Provider:

* `process` startet lokale DuckDB-CLI-Prozesse für die Entwicklung.
* `static` routet auf extern betriebene Quack-Server. Diese Engines sind *permanent*: Das Gateway beendet und
  drained sie nie. Schlagen `provider.static.failureThreshold` Health-Probes in Folge fehl (Default 3), nimmt
  das Gateway sie aus dem Verkehr und schließt ihre Sessions; ein erfolgreicher Probe holt sie zurück.
  `CONNECTION` ist mit `static` nicht möglich.

## 8. Authentifizierung, Optionen, Policy

* `auth.mode`:
  * `static`: YAML-Datei mit Benutzern, Gruppen und SHA-256-Hashes der Tokens; Hot-Reload. Eine Änderung gilt
    auch für offene Sessions: Bei jeder Session-Prüfung (`session.checkInterval`, Default 5 s) schließt das
    Gateway jede Session, deren Benutzer entfernt oder gesperrt wurde, deren Token entfernt wurde oder abgelaufen
    ist oder deren Benutzer nicht mehr in der Gruppe einer `GROUP`-Session ist. Eine laufende Query bricht es
    dabei auf der Engine ab, der Client bekommt beim nächsten Request „access revoked: …“. Nach einer Änderung
    der Datei dauert das höchstens `auth.static.reloadInterval` plus `session.checkInterval`. Eine ungültige
    Datei ändert nichts, eine gültige leere Liste (`users: []`) schließt alle Sessions. Bei Sessions, die nach
    einem Neustart übernommen wurden, kennt das Gateway das Token nicht und prüft nur Benutzer und Gruppe, das
    aber schon beim ersten Request, bevor ein Request die Session benutzen kann.
  * `jwt`: HS*/RS*/ES*/EdDSA über Datei-Keys oder JWKS; Claims für User und Gruppen konfigurierbar. Das Gateway
    prüft das Token beim Verbindungsaufbau; offene Sessions laufen danach weiter, auch über `exp` hinaus. Mit
    `auth.jwt.closeSessionsAtExpiry: true` schließt es eine Session bei der ersten Session-Prüfung nach `exp`
    (ohne `leeway`); für Sessions, die nach einem Neustart übernommen wurden, kennt es `exp` nicht.
  * `none`: nur Entwicklung; der Benutzer kommt aus der Option `user`. In den anderen Modi wird diese Option
    abgelehnt.
* Optionen, die Clients setzen dürfen:
  * `share_level` (`connection`, `user`, `group`, `server`)
  * `subdomain`
  * `profile`
  * `group`
  * `memory`, `cpu`: Größe der Engine innerhalb von `profiles.<name>.sizing` (siehe unten)
  * `user` (nur bei `auth.mode=none`)
* Beispiele (Client):

  ```sql
  -- Variante A: Optionen im Token (funktioniert immer)
  CREATE SECRET (TYPE quack, TOKEN 'mein-token?share_level=connection&profile=l',
                 SCOPE 'quack:quackmux.example.com:9494');
  -- Variante B: Optionen als HTTP-Header (nicht mit ssl_fingerprint)
  CREATE SECRET (TYPE quack, TOKEN 'mein-token', SCOPE 'quack:quackmux.example.com:9494',
                 EXTRA_HTTP_HEADERS MAP {'X-Quackmux-Share-Level': 'server', 'X-Quackmux-Subdomain': 'bi'});
  ATTACH 'quack:quackmux.example.com:9494' AS lake;   -- ggf. (DISABLE_SSL true) ohne TLS
  ```
* Größe pro Session (`profiles.<name>.sizing`): Das Profil ist die Vorlage, der Client wählt Speicher und CPU
  in den Grenzen `min`/`max`, aufgerundet auf `step`. `config.Config.SizedProfile` skaliert eine Kopie des Profils:
  Speicher-Limit (sonst -Request) wird der gewünschte Wert, der andere behält sein Verhältnis, ebenso
  `memory_limit`, `max_temp_directory_size` und das `ephemeral-storage`-Limit (Auslagerung plus bisheriger
  Abstand); CPU-Request (sonst -Limit) wird der gewünschte Wert, ein CPU-Limit und `threads` skalieren mit. Die
  Größe ist Teil des Engine-Keys, im Text hinter dem Profil: `USER/alice/default/s;cpu=2,memory=8Gi#0`. Keys ohne
  Größe bleiben wie in 0.2, damit Hashes, Labels und Volume-Namen gleich bleiben; ein Gateway 0.2 liest einen Key
  mit Größe als Profil `s;cpu=2,memory=8Gi`, findet den Pod also, hält seine Spec für veraltet und lässt ihn
  auslaufen. Der Spec-Hash gilt pro Profil und Größe; eine Größe, die das Profil nicht mehr erlaubt, ist veraltet.
  Engines eigener Größe kommen nie aus dem Warm-Pool. `maxEngines` und `maxEnginesPerUser` eines Profils zählen
  alle seine Größen zusammen. Nicht mit `persistence` und nicht mit dem Provider `static`.
* Policy:
  * Profile: `allowedShareLevels`, `allowedUsers`, `allowedGroups`, `allowedSubdomains` (Pflicht mit
    `persistence`, ohne Wirkung bei `CONNECTION`).
  * `overrides[]` (erster Treffer gewinnt): eigene Defaults, `allowedShareLevels`, `allowedProfiles` und
    `maxSessions` je Benutzer- oder Gruppenmatch. Die Defaults `memory` und `cpu` (des Overrides, dann die
    globalen unter `defaults`) gelten nur, wo das Profil die Größe für das Share-Level erlaubt und der Wert in
    seine Grenzen passt; sonst greift der nächste, und zuletzt behält die Session die Größe des Profils.
  * Limits:
    * `maxSessions`
    * `maxSessionsPerUser`
    * `maxEngines`
    * `maxEnginesPerUser`: Engines, die Sessions des Benutzers gestartet oder (aus dem Warm-Pool) übernommen
      haben, über alle Share-Levels. Sonst könnte jeder Benutzer SERVER- oder GROUP-Engines für beliebige
      Subdomains starten, bis `maxEngines` alle anderen aussperrt.
    * `maxStartingEngines`
    * `queryTimeout`: Zeitlimit pro Query, auch je Profil und Override (Abschnitt 5.3)
* Isolation: Bei `GROUP`/`SERVER` teilen sich Benutzer denselben Datenbankzustand und dieselben Rechte der
  Engine. Wer Mandantentrennung braucht, nutzt `USER` oder `CONNECTION`.

## 9. Betrieb

* **Admin-API** (eigener Port 9495, Bearer-Token):
  * `GET /api/v1/sessions[?user=]`
  * `GET|DELETE /api/v1/sessions/{id}`
  * `POST /api/v1/sessions/{id}/cancel`
  * `GET /api/v1/engines`
  * `POST /api/v1/engines/{id}/drain`
  * `DELETE /api/v1/engines/{id}`
  * `GET /api/v1/volumes[?owner=]`, `DELETE /api/v1/volumes/{name}` (Daten-Volumes persistenter Profile; beides
    nur auf dem Leader mit vollständiger Registry; Löschen nur, solange weder eine Engine des Schlüssels noch ein
    anderer Pod den Claim nutzt, was der Provider in der API prüft)
  * `/healthz`, `/readyz`, `/metrics` (Prometheus)
* **Metriken:**
  * `quackmux_sessions{share_level,profile}` und `quackmux_sessions_opened_total`,
    `quackmux_sessions_closed_total{reason}`
  * `quackmux_engines{state,share_level,profile}` und `quackmux_engine_starts_total{result}`,
    `quackmux_engine_start_seconds`
  * `quackmux_orphan_sweeps_total{result}` (je wiedergefundener Engine `ok`, `failed` oder `skipped`) und
    `quackmux_orphaned_connections_closed_total`
  * `quackmux_requests_total{type,outcome}`, `quackmux_request_seconds{type}`, `quackmux_bytes_total{direction}`
  * `quackmux_auth_failures_total{method}`
  * `quackmux_query_timeouts_total{profile,result}`: Queries, die das Zeitlimit abgebrochen hat (Abschnitt 5.3)
  * mit HA: `quackmux_is_leader`, `quackmux_leader_label`, `quackmux_leader_label_updates_total{action,result}`.
    Gehaltene Requests zählt die haltende Replika in `quackmux_requests_total` mit `outcome="relayed"` (an die
    bedienende weitergeleitet; die zählt ihn ein zweites Mal mit ihrem eigenen Ergebnis), `relay_failed`
    (weitergeleitet, aber ohne vollständige Antwort, kann gelaufen sein; oder die Weiterleitung scheiterte aus
    einem anderen Grund als der Zeit, bevor etwas hinausging, etwa am Zertifikat, dann lief er nicht) oder
    `held_timeout` (bis zur Frist bediente keine Replika, oder die Übergabe gab auf; lief nicht). `not_leader`
    zählt ein Follower nur noch, wenn er nicht weiterleiten darf, in der Praxis bei einem schon weitergeleiteten
    Request. Dazu `quackmux_hold_seconds{result}` (Dauer des Haltens: `relayed`, `local`, `timeout`,
    `relay_failed`, `client_gone`) und `quackmux_relay_seconds{result}` (Dauer der Weiterleitung: `relayed`,
    `relay_failed`, `not_sent`, `client_gone`, `client_error`)
* **Audit-Log** (optional): jede Query (`PREPARE_REQUEST`) mit User, Session, Engine, `client_query_id` und
  gekürztem SQL als strukturierte Logzeile. Statements, die Zugangsdaten enthalten können (`CREATE SECRET`,
  `secret`, `passw`, `pwd`, `token`, `AccountKey`, `sig=` irgendwo im Text, URLs mit Benutzer und Passwort), loggt
  das Gateway ohne ihren Text (`redacted=true`). Die Erkennung ist bewusst grob und schwärzt im Zweifel. Bricht das
  Query-Zeitlimit eine Query ab, folgt eine Zeile `query timeout` mit derselben `clientQueryId`.
* **CORS**: wie der Stock-Server (`OPTIONS /quack`, `Access-Control-Allow-Origin`), für DuckDB-Wasm. Requests mit
  einem `Origin`-Header (Browser senden ihn bei jedem POST, die DuckDB-Clients nie) aus nicht erlaubten Origins
  lehnt das Gateway ab. Default ist `["*"]`, mit `auth.mode: none` aber keiner: Sonst könnte jede Webseite über
  den Browser eines Benutzers, der das Gateway erreicht, Queries ausführen.

## 10. Bekannte Grenzen

* Fährt das Gateway herunter, laufen Requests bis zu `server.drainTimeout` weiter. Eine Query, die dann noch auf
  ihre Engine wartet, bekommt einen Fehler und wird auf der Engine abgebrochen (siehe 6); bei einem Absturz oder
  Failover bekommt der Client einen Fehler. Die Session bleibt erhalten. Ohne HA ist jeder Rollout eine
  kurze Unterbrechung (`Recreate`); ohne Unterbrechung ersetzen lässt sich das Gateway nur mit HA.
* Mit HA ist ein geordneter Wechsel des Leaders nur ohne Lücke, wenn kube-proxy (ab Kubernetes 1.28) oder sein
  Ersatz auf beendete, noch bedienende Endpoints zurückfällt (Abschnitt 6). Sonst sehen Clients zwischen dem
  Beginn des Shutdowns und der Übernahme eine kurze Lücke wie bis 0.2.x. Der Absturz oder das Einfrieren des
  Leaders bleibt in jedem Fall sichtbar: Bis der Follower nach `ha.leaseDuration` übernimmt, bedient niemand.
* Weiterleiten kostet einen zusätzlichen Weg durchs Pod-Netz und Speicher für gepufferte Bodies (aus
  `server.upstream.bufferBudgetBytes`, je Benutzer `maxBufferedBytesPerUser`). Bricht eine Weiterleitung ab,
  nachdem der Body hinausging, wiederholt das Gateway sie nicht; der Client bekommt einen Fehler und weiß nicht,
  ob die Anweisung lief.
* Der erste Rollout von einem Gateway bis 0.2.x hat noch die alte Reihenfolge (Label weg, dann Lease frei): Der
  alte Leader hält und leitet nicht weiter und antwortet „shutting down“ (seine Follower entfernt der Rollout
  vorher). Erst ab dem zweiten Rollout greift die Übergabe ohne Lücke.
* Der Kopf `X-Quackmux-Relay` ist gegen Fälschung ohne Session-Key geschützt, nicht gegen Wiederholung: Binnen
  60 s lässt sich ein mitgeschnittener Kopf für eine falsche Client-Adresse im Log nutzen (nur Zuordnung, keine
  Rechte). Ohne `server.tls` läuft die Weiterleitung im Klartext. Ein Client, der den Kopf selbst sendet,
  schaltet für seinen Request das Weiterleiten ab: Er wird auf einer Replika, die nicht bedient, sofort
  abgelehnt statt gehalten.
* Optionen per Header funktionieren nicht mit `ssl_fingerprint`-Pinning. Dieser Client-Pfad sendet keine
  Extra-Header. Dort Token-Optionen nutzen.
* Das Gateway prüft kein SQL. Autorisierung innerhalb geteilter Engines bleibt Sache der Engine (Init-SQL,
  Rechte der angehängten Daten) oder der Wahl des Share-Levels. Das Engine-Image bringt dafür ein Makro für
  `quack_authorization_function` mit, eine Sperrliste über den SQL-Text. Das Gateway selbst sendet außer
  Handshake, Heartbeats, `DISCONNECT` und `CANCEL` nur wenige feste Anfragen: das Listing der Verbindungen einer
  Engine nach einer Übernahme (Abschnitt 6) und, mit `resetOnIdle` (5.2), das Listing ihrer Datenbanken und
  `DETACH DATABASE IF EXISTS "…"`.
* Das Makro gehärteter Engines kann das Gateway nicht von Clients unterscheiden: Es bekommt nur Verbindungs-ID
  und SQL-Text, die IDs vergibt der Server, und das Gateway meldet sich mit demselben Engine-Token an wie die
  Sessions, die es weiterreicht. Einen Kanal, den das Makro prüfen und den kein Client nachspielen kann, bietet
  das Protokoll nicht; jede Ausnahme im Makro gilt für alle Sessions. Das Makro `quackmux_authorize` lehnt das
  Listing der Verbindungen deshalb ab, und gehärtete Engines räumt das Gateway nicht auf. Das Listing der
  Datenbanken (`resetOnIdle`) lässt es durch, denn die Namen der Datenbanken sieht jede Session ohnehin; `DETACH`
  lehnt es ab wie `ATTACH`, so dass Sessions dort nichts anhängen, was das Gateway lösen müsste. Die Variante `quackmux_authorize_listing`
  (ein `SET` im Init-SQL) lässt genau einen festen Text durch, der nur die IDs liest
  (`SELECT connection_id FROM quack_active_connections()`, nie die Spalte `query` mit dem SQL anderer Sessions),
  als Vergleich des ganzen Texts Byte für Byte (`COLLATE c`, auch unter einer anderen `default_collation`). Jede
  Session sieht damit die Verbindungs-IDs der Engine, und die sind Bearer-Credentials (4.2): Wer den Port der
  Engine direkt erreicht, kann fremde Verbindungen benutzen. Die Variante passt nur, wenn außer dem Gateway
  niemand den Port erreicht (durchgesetzte NetworkPolicy, Firewall). Die Fälle in
  `images/engine/authorize-cases.tsv` prüfen beide Varianten und dass jede Abwandlung des Texts scheitert.
* Der Schleifenschutz (4.1) ist kein Sicherheitsmechanismus: Eine Session kann mit `CLIENT_ID '…'` im `ATTACH`
  oder `SET quack_default_client_id` eine andere Kennung senden (gehärtete Engines lassen beides nicht zu). Für
  gewollte Verbindungen, etwa zu einer anderen quackmux-Installation, ist `CLIENT_ID` der vorgesehene Weg; einen
  Schalter in der Konfiguration gibt es nicht. Engines,
  die ein Gateway ohne Schutz gestartet hat, und statische Engines ohne die Variable erkennt das Gateway nicht.
* Query-Zeitlimit (Abschnitt 5.3): Eine Query, für die gerade kein Request wartet, bricht das Gateway erst beim
  nächsten Request für sie ab. Eine beantwortete Query, die der Client nicht (zu Ende) abholt, kann auf der Engine
  so lange weiterlaufen, bis sie fertig ist, die nächste Query der Session sie ersetzt oder die Session endet; das
  gilt auch für die späteren Anweisungen eines PREPARE mit mehreren Anweisungen, und `inline_rows 0` lässt die
  Engine schon nach dem Planen antworten. Eine harte Grenze gibt `SET GLOBAL max_execution_time` mit
  `lock_configuration` im `initSQL` (mit `catalogViews` im `postStartSQL`). Holt der Client nach dem Limit ab,
  bekommt er den Fehler und das Gateway zählt `cancelled`, auch wenn die Anweisung schon fertig war. Überlappen sich
  PREPAREs einer Session (nur Clients, die sie parallel schicken), kann ein FETCH oder Upload bis zum Limit einer
  anderen Query laufen, die er bedienen kann. Scheitert das CANCEL, bekommt der Client den Fehler, die Query kann
  aber auf der Engine weiterlaufen (`result="failed"`). Das gilt auch für eine Query mit `{0,0}`, nach der schon ein
  weiteres PREPARE der Session kam (nur Clients, die PREPAREs parallel schicken). Queries und Uploads, die vor einem
  Gateway-Neustart begannen, zählen erst ab dem ersten FETCH danach. Mit `auth.mode: jwt` gelten für Sessions, die
  nach einem Neustart übernommen wurden, keine Overrides nach Gruppen. Eine Session mit 64 Queries, die die Engine
  noch ausführen kann, bekommt für weitere PREPAREs einen Fehler (nur Clients, die viele PREPAREs zugleich offen
  haben). Ein Abbruch über die Admin-API (`POST /api/v1/sessions/{id}/cancel`) geht am Zeitlimit vorbei: Wartete
  gerade kein Request auf die Query, hält das Gateway sie weiter für unfertig; ein FETCH nach ihrem Limit bekommt
  dann den Fehler des Zeitlimits. Stirbt das Gateway, während es das `DISCONNECT` einer geschlossenen Session
  zurückhält, bleibt deren Backend-Verbindung offen wie eine verwaiste Verbindung (nächster Punkt).
* Verwaiste Verbindungen (Abschnitt 6) bleiben bis zum Ablauf ihrer Engine-Lease (`session.backendHeartbeatTimeout`
  plus `session.heartbeatGrace` nach der Übernahme, mit den Defaults gut eine Stunde); hat der vorige Prozess eine
  längere Lease verlangt, bis zum nächsten Neustart. `quack_active_connections()` von DuckDB v2.0.0 schreibt alle
  Zeilen in einen Vektor und scheitert über 2048 Verbindungen; solche Engines räumt das Gateway nicht auf.
* Der Client verlangt eine exakte Protokollversion (3). Neue Quack-Versionen erfordern ein Gateway-Update. Das
  Gateway lehnt unbekannte Felder im Handshake ab, statt sie still zu verfälschen.
* Entzug des Zugangs (Abschnitt 8): Mit `auth.mode: jwt` gibt es keinen Widerruf, offene Sessions laufen bis zu
  ihrem Ende, mit `closeSessionsAtExpiry` bis `exp`. Mit beiden Modi wendet das Gateway eine geänderte Policy
  (Profile, Overrides, Limits) nicht auf offene Sessions an, nur auf neue. Verlässt ein Benutzer eine Gruppe, enden
  nur seine `GROUP`-Sessions dieser Gruppe, nicht Sessions, für die die Gruppe ein Profil oder ein Override
  freigab. Wird nur ein Token entfernt und erreicht das `DISCONNECT` die Engine nicht, kann die Session nach einem
  Neustart oder Failover des Gateways zurückkommen: Das neue Gateway kennt weder Tombstone noch Token und prüft nur
  den Benutzer. Sicher sperrt `disabled: true` oder das Entfernen des Benutzers.
* Der Verkehr zwischen Gateway und Engines der Provider `kubernetes` und `process` ist unverschlüsselt (HTTP),
  mit dem Engine-Token im Klartext. Er enthält das SQL und die Ergebnisse aller Sessions. Gateway und Engines
  gehören deshalb in ein Netz, in dem sonst niemand mitlesen kann (in Kubernetes: die NetworkPolicy aus
  `deploy/kubernetes/base` mit einem CNI, das sie durchsetzt, bei Bedarf ein Service-Mesh mit mTLS). Der
  `static`-Provider spricht externe Quack-Server auch per `https://` an.
