# Übergabe: quackmux weiterbauen (Stand 2026-12-12, Release 0.3.1)

Diese Datei ist der Übergabeprompt für eine neue Claude-Code-Session in der Cloud. Sie ist vollständig und
braucht keinen weiteren Kontext.

---

## Auftrag (Originalanforderung)

> Idealerweise hätten wir eine Art Kyuubi für Quack: Man kann mit Quack verbinden, und über Optionen werden die
> Anfragen auf einen gesharten Pod oder individuelle Pods gemultiplext. Das Session Management (Timeout,
> Aufräumen der Pods etc.) hätte eine gewisse Komplexität.

Quack ist das HTTP-Client-Server-Protokoll von DuckDB (seit 1.5.3, stabil in 2.0.0 LTS). Dieses Repo
(**quackmux**) ist ein Gateway in Go 1.26: Clients machen `ATTACH 'quack:gateway:9494'`, das Gateway
authentifiziert sie und routet jede Verbindung je nach Share-Level (CONNECTION/USER/GROUP/SERVER, wie bei Apache
Kyuubi) auf Engine-Pods mit DuckDB und `quack_serve`. Diese Pods startet und beendet es selbst.

**Zuerst lesen:** [README.md](../README.md), [docs/design.md](design.md), [docs/protocol.md](protocol.md),
[docs/research-notes.md](research-notes.md). Die verifizierten Fakten, auf denen das Design beruht, stehen in
den Research-Notes, die gegen DuckDB v2.0.0 geprüften im Abschnitt „Verified against the released DuckDB v2.0.0“.

## Stand

**Verifiziert vom 2026-11-20 bis zum 2026-11-25 unter linux/amd64** (Cloud-Sandbox mit Docker und kind):

* `go build ./...`, `go vet ./...` und `gofmt -l .` sind sauber. `go test ./... -count=1` und
  `go test -race ./...` sind grün; drei Race-Läufe hintereinander ohne Befund.
* Gegen das veröffentlichte DuckDB v2.0.0 (`d54cbbe3df`, quack `f96420ed46`):
  * Engine- und Gateway-Image gebaut (`make docker-engine docker-gateway`), der Selbsttest des Engine-Images
    besteht.
  * `test/e2e/compose/run.sh`: alle Szenarien grün (seit 2026-11-25 a–l, seit 2026-12-08 a–m, seit 2026-12-11
    a–n), darunter Query-Zeitlimit, gehärtete Engine, verwaiste Verbindungen, TLS mit gepinnten und CA-prüfenden
    Clients, `catalogViews` ohne Iceberg (n: das `initSQL` des Gateways in echten Engines, die umgeschriebene
    Tabellenabfrage eines Clients 2.0.0; der Lauf vom 2026-12-11 nutzte lokal gebaute Images) und der
    Schleifenschutz).
  * `test/e2e/kind/setup.sh` und `test.sh` (Kubernetes v1.37, Overlay `dev`): alle Szenarien grün (seit
    2026-11-22 k1–k8, seit 2026-12-08 k1–k12, seit 2026-12-11 k1–k13), auch der Gateway-Neustart mit
    Session-Adoption, die persistenten Profile, eine Engine-Größe mit ihren Grenzen, das Zurücksetzen im Leerlauf
    (`resetOnIdle`), die Selbstabschaltung einer Engine ohne Gateway (`gatewayTimeout`), der Schleifenschutz und
    eine Größe, die der Client wählt (k13).
  * `test/e2e/kind/ha.sh` (Overlay `ha`, zwei Replikas, echte Secrets): alle Szenarien grün (seit 2026-11-22 h1–h6
    und h4b, seit 2026-12-11 h1–h8 und h4b). Geprüft werden Leader-Wahl, das Weiterleiten durch einen Follower,
    die Übergabe ohne Lücke beim Löschen, Rollout und Eviction des Leaders mit einem Client, der ohne Pause fragt,
    ein eingefrorener und wieder aufgeweckter Leader, ein hängender Rollout, ein persistenter Schlüssel beim
    Failover, eine lange Query und ein `ATTACH` während des Engine-Starts über die Übergabe hinweg, jeweils mit
    zwei angehängten Clients.
  * Helm-Chart: `go test ./test/helm/` vergleicht es Objekt für Objekt mit `kubectl kustomize` von `base` und
    `overlays/ha` (mit Helm 3.22 und 4.3); `test/e2e/kind/helm.sh` prüft es in kind (i, o, u, g, h, c, r, d:
    Installation, ein Gateway pro Namespace, Upgrade mit erhaltenen Secrets, Umstieg auf HA, hängender Rollout,
    Rollback, Deinstallation), dazu `test.sh` k1–k8 gegen ein Helm-Release.
  * Wire-Codec: 400 mitgeschnittene Nachrichten (Client ↔ Server, Client ↔ Gateway, Gateway ↔ Engine) dekodieren
    und kodieren byte-genau (`internal/wire/testdata/duckdb-v2.0.0`, `realtraffic_test.go`).
  * Der `process`-Provider läuft mit der echten CLI.
* Adversariales Gesamt-Review aus fünf Blickwinkeln (Protokoll, Nebenläufigkeit, Fehlerfälle, Security,
  Kubernetes): 36 Funde nach Deduplizierung. Jeder Fund wurde mit einem PoC-Test (meist gegen den Code, teils
  gegen echtes DuckDB) gegengeprüft. Alle sind behoben oder als Grenze dokumentiert, jeder Fix hat einen
  Regressionstest. Kurzfassung unten.

| Bereich | Pfad | Status |
|---|---|---|
| Wire-Codec (Header, Handshake, Fehler, Kontrollnachrichten) | `internal/wire` | fertig, gegen Mitschnitte von DuckDB v2.0.0 geprüft |
| Proxy (Handshake, Routing, Header-Rewrite, Puffern/Streaming, lokale Heartbeats/DISCONNECT, Audit) | `internal/proxy` | fertig, Integrationstests gegen den Fake-Server `internal/quacktest`, E2E gegen DuckDB v2.0.0 |
| Sessions (versiegelte IDs ≤ 140 Zeichen, Timeouts, Lease, Keepalive, Adoption, Tombstones) | `internal/session` | fertig |
| Engine-Manager (Single-Flight-Start, Pools, Warm-Pool, Drain, Spec-Drift, Recovery-Grace, permanente Static-Engines) | `internal/engine` | fertig |
| Provider: Kubernetes, process (lokal), static, fake | `internal/engine/*` | fertig; Kubernetes in kind, process mit echter CLI geprüft |
| Auth: static (SHA-256-Token-Datei, Hot-Reload, SIGHUP, Widerruf beendet offene Sessions), jwt (HS/RS/ES/EdDSA, JWKS, optional Session-Ende bei `exp`), none | `internal/auth` | fertig |
| Policy (Optionen, Defaults, Overrides, Rechte), Config (YAML-Schema, Defaults, Validierung, Vererbung zwischen Profilen mit `profileDefaults` und `extends`, Warnungen zu Größen) | `internal/policy`, `internal/config` | fertig |
| Admin-API, Metriken, Leader-Election | `internal/admin`, `internal/metrics`, `internal/ha` | fertig; Leader-Election in kind mit Failover geprüft |
| Binary | `cmd/quackmux` (`serve`, `validate`, `token`, `hash-token`, `version`) | fertig |
| Engine-Image (tini, FIFO-Entrypoint, quack/httpfs vorinstalliert), Gateway-Image | `images/engine`, `Dockerfile` | gebaut und mit DuckDB v2.0.0 geprüft |
| Kustomize (base, overlays `dev` und `ha`), Beispielkonfigurationen | `deploy/kubernetes`, `examples` | `dev` und `ha` in kind deployt und getestet; `base` per `kubectl apply --dry-run=server` geprüft |
| Helm-Chart (gleichwertig zu `base` und `overlays/ha`) | `deploy/helm/quackmux`, `test/helm` | in kind installiert, aktualisiert, auf HA umgestellt und deinstalliert; CI prüft Lint, Schemas und den Abgleich mit Kustomize |
| CI, Nightly-HA, Release (Binaries, Images auf GHCR, Chart-Paket) | `.github/workflows`, `scripts`, [docs/releasing.md](releasing.md) | in Betrieb; Releases 0.1.0, 0.1.1, 0.2.0, 0.3.0 und 0.3.1 |
| E2E-Tests (Docker Compose, kind, kind-HA) | `test/e2e` | ausgeführt und grün (siehe oben) |

## Harte Randbedingungen

Diese Regeln nicht brechen:

1. **Gateway-Connection-IDs ≤ 156 Bytes.** Sonst wirft der DuckDB-Client beim INSERT eine `InternalException` und
   invalidiert seine gesamte Datenbank (`quack_send_data.cpp:99`). `session.MaxIDLength` ist auf 140 gesetzt,
   ein Test sichert das ab. Beobachtet wurden 88 bis 90 Zeichen.
2. **Fehler immer als HTTP 200 mit `ERROR_RESPONSE`.** Ein schon gelesener Request bekommt immer eine Antwort.
   Ein Verbindungsabbruch ohne Antwort kann libcurl einen POST wiederholen lassen, dann läuft eine Query doppelt.
   Das gilt auch beim Herunterfahren (`Gateway.AbortQueries`).
3. **Routing nur über die `connection_id` im Header**, nie über TCP-Verbindungen. Clients schicken bis zu 256
   parallele FETCH-Long-Polls pro Session.
4. **Keine kurzen Timeouts auf PREPARE, FETCH oder SEND_DATA.** Sie blockieren serverseitig beliebig lange, der
   Client wartet bis zu 24 h. Kurze Deadlines gelten nur vor der Authentifizierung
   (`server.readHeaderTimeout`) und für den Handshake zur Engine (`server.upstream.handshakeTimeout`).
5. **Puffern statt durchstreamen** (bis 100 MiB Request, 64 MiB Response, Budget 1 GiB). Die Engine bricht
   Verbindungen ab, die 5 s stocken.
6. **Client-Heartbeats und DISCONNECT beantwortet das Gateway lokal.** Die Engine-Lease (1 h) erhält es selbst
   per Keepalive, auch während langer Requests.
7. **Fremde oder unbekannte Connection-IDs nie weiterleiten.** Nur versiegelte IDs (AES-GCM) werden geroutet.
8. Doku für Nutzer und Betreiber auf Deutsch, Code-Kommentare auf Englisch.
9. **Weiterleiten zwischen Replikas (HA): höchstens ein Weg, ein Body höchstens einmal.** Ein Request mit
   `X-Quackmux-Relay` wird nie erneut weitergeleitet. Ein Body, der beim Weiterleiten hinausging, wird nie erneut
   gesendet, außer die Gegenseite hat ihn mit „gateway is not ready“ abgelehnt (dann lief er nicht); nach einem
   Abbruch bekommt der Client einen Fehler, der sagt, dass der Request gelaufen sein kann (Regel 2).

## Was das Review geändert hat

Die Commits auf dem Branch erklären jeden Fix im Detail; hier die Übersicht:

* **Engine-Lease:** Das Gateway hält die Lease der Backend-Verbindung auch während langer Requests am Leben
  (vorher lief sie nach 1 h ab, und die Session war tot).
* **Engine-Lebenszyklus:** Nach einem Neustart wiedergefundene Engines starten nicht neu in den Startup-Timeout,
  gescheiterte Launches bleiben nicht ewig TERMINATING, der Warm-Pool füllt mit Backoff nach. Gibt es nach einem
  Neustart zwei Engines für einen Schlüssel, bekommen neue Sessions deterministisch die ältere, die andere geht
  auf DRAINING.
* **Sessions:** Eine adoptierte Session gilt erst nach einem bestätigenden Heartbeat bei der Engine als
  übernommen. Vom Gateway geschlossene Sessions kehren nicht als Geister zurück. Backend-Verbindungen werden auch
  dann mit DISCONNECT geschlossen, wenn der Client mitten im Handshake verschwindet.
* **Limits:** `limits.maxEnginesPerUser` zählt jede Engine, die ein Benutzer verursacht hat: auch `SERVER`- und
  `GROUP`-Engines für neue Subdomains, Warm-Claims und geclaimte Warm-Engines nach einem Neustart.
* **HTTP-Seite:** Nicht authentifizierte Requests haben eine Read-Deadline. Requests mit einem `Origin` außerhalb
  von `server.allowedOrigins` werden abgelehnt; mit `auth.mode: none` ist standardmäßig kein Origin erlaubt.
  Fehlerantworten der Engine zählen zum Puffer-Budget. Beim Herunterfahren bekommen wartende Queries eine
  Fehlerantwort und werden auf der Engine abgebrochen.
* **Kubernetes:**
  * Das Init-SQL liegt im Engine-Secret statt in der Pod-Spec.
  * Literale Env-Werte sind gegen die `$(VAR)`-Expansion des Kubelets escaped.
  * Engines tolerieren einen verlorenen Node 60 s statt 300 s.
  * Die NetworkPolicy sperrt den Metadaten-Endpunkt, und Engines erreichen den Admin-Port nicht.
  * Engine-Container starten nie in place neu.
  * `QUACKMUX_STOP_TIMEOUT` folgt der Grace Period.
  * Image und Pull-Policy aus dem `podTemplate` wirken.
* **Security und Betrieb:**
  * Die öffentlichen Beispiel-Secrets werden abgelehnt.
  * Die Admin-API lauscht ohne Token nur auf Loopback, eine leere Token-Datei ist ein Fehler.
  * Das Audit-Log schwärzt Statements mit Zugangsdaten.
  * `hash-token` liest von stdin.
  * Der static-Provider nimmt eine Engine erst nach `failureThreshold` Fehlschlägen aus der Rotation.
  * `quackmux validate` prüft Provider und Leader-Election ohne Cluster.

## Was der HA-Test gefunden hat

`test/e2e/kind/ha.sh` hat vier Fehler gefunden, die die Unit-Tests nicht zeigten. Alle sind behoben, mit
Regressionstests:

* **Ein aufgeweckter Leader schloss fremde Sessions.** Ein eingefrorener Leader (SIGSTOP) sah nach dem Aufwachen
  die Heartbeats seiner Sessions fehlen, weil sie beim neuen Leader angekommen waren. Er schloss die Sessions
  mit `DISCONNECT` an die Engine; der Client mit kurzer Heartbeat-Lease war danach tot. Jetzt handeln
  Session-Reaper und Engine-Reconciler nur mit frischer Lease (`ha.Elector.Fresh`). Nach einer Prozesspause
  überspringt der Reaper eine Runde, auch ohne HA.
* **Derselbe Leader gab die Lease des neuen Leaders frei.** client-go 0.37 (`tryRelease`) liest die Lease und
  entscheidet dann nach dem zuletzt beobachteten Stand. Das Update ging ohne Konflikt durch. Folge: ein zweiter,
  unnötiger Failover und kurz zwei Prozesse, die sich für den Leader hielten. Der Lock-Wrapper schreibt eine
  Freigabe jetzt nur, wenn die gerade gelesene Lease uns gehört.
* **Beim geordneten Herunterfahren lief die Lease ab, statt freigegeben zu werden.** Der Prozess endete, bevor
  der Elector die Freigabe geschrieben hatte. `runCtx` hing am Signal-Kontext, Fund R war in diesem Punkt nicht
  wirklich behoben. Die Übergabe dauerte 17–22 s statt 1–4 s. Jetzt gibt der Leader die Lease zuerst ab,
  wartet darauf und lässt danach die laufenden Requests auslaufen. Ohne HA stoppt die Hintergrundarbeit erst
  nach dem Drain.
* **Der dokumentierte Rollout konnte hängen bleiben.** Die alte ReplicaSet ersetzt den gelöschten Leader durch
  einen Pod mit altem Template. Der gewann die Lease mitunter gegen den neuen Follower, und der Rollout stand
  wieder. Ein frisch gestarteter Prozess bewirbt sich jetzt erst nach `3 × ha.retryPeriod`.

Nebenbei: Ein Gateway im Shutdown meldet sich jetzt mit dem Signal sofort nicht mehr ready (ein HA-Leader seit
der make-before-break-Übergabe erst, wenn sein Nachfolger bedient).

## Make-before-break-Übergabe (F2, in 0.3.0)

Ausgeliefert mit 0.3.0 ([Release-Notes](releases/0.3.0.md)). Ziel: Ein geordneter Wechsel des Leaders (Rollout,
`kubectl delete pod`, `kubectl drain`) ist für Clients nur eine Verzögerung, kein Fehler. Code in `cmd/quackmux/handover.go`,
`internal/proxy/hold.go`, `internal/proxy/relay.go`, `internal/ha/peer.go`; Beschreibung in
[docs/design.md](design.md), Abschnitt 6 („Geordnete Übergabe“, „Weiterleiten“), Betrieb in
`deploy/kubernetes/README.md`, „Hochverfügbarkeit“.

* **Reihenfolge:** Der Leader gibt beim SIGTERM sofort die Lease frei, behält aber Label und Readiness (kube-proxy
  ≥ 1.28 routet weiter auf den beendeten, noch bedienenden Pod), hält neue Requests an und leitet sie an den
  Nachfolger weiter, sobald der bedient (höchstens `ha.handoverTimeout`, Default 20 s). Erst dann entfernt er sein
  Label, leitet noch `ha.deregistrationDelay` (3 s) weiter, schließt den Listener und lässt laufende Requests bis
  `server.drainTimeout` (neu, mit HA Default 9 min; `server.shutdownTimeout` bleibt als alter Name) auslaufen.
  Bis 0.2.0 war es umgekehrt: Label weg, Lease frei, kurze Lücke.
* **Halten und Weiterleiten:** Jede Replika, die nicht bedient, auch ein Follower, hält Quack-Requests an und
  leitet sie an die bedienende weiter (`ha.PeerFinder`: Halter der Lease mit Label, ready, Pod-IP). Kopf
  `X-Quackmux-Relay` mit HMAC aus dem Session-Key (HKDF, Info `quackmux/relay-hmac/v1`), Hop-Limit 1, mit
  `server.tls` auf das eigene Zertifikat gepinnt. Neue Ausgänge `relayed`, `relay_failed`, `held_timeout`,
  Histogramme `quackmux_hold_seconds` und `quackmux_relay_seconds`.
* **Reihenfolge nachgeschärft (Review):** Nur ein geordneter Shutdown (Signal) eines bedienenden Leaders behält
  Label und Readiness; ein Leader, der die Lease verloren hat oder mit einem anderen Fehler endet, bleibt
  „shutting down“ und gibt sein Label ab, hält und leitet aber weiter (`readiness.holdsOn`). Ein neuer Leader,
  der eine abgelaufene Lease übernimmt, entfernt das Label des vorigen erst, wenn sein eigenes gesetzt und sein
  Pod Ready ist (`Labeler.RemoveStale`). Das Warten auf die Freigabe der Lease zählt in `ha.handoverTimeout`.
  Das Budget enthält jetzt die 2 s für das Entfernen des Labels: `ha.handoverTimeout` + 2 s +
  `ha.deregistrationDelay` + `server.drainTimeout`, im Chart plus 15 s Reserve (Default 580 s).
* **Weiterleiten nachgeschärft (Review):** Eine Engine mit `share_level=connection`, die ein Handshake selbst
  gestartet hat, beendet das Gateway, wenn die Leader-Rolle endet, bevor sie bereit ist (`reason="handover"`);
  der Nachfolger startet für den weitergeleiteten Handshake eine eigene (vorher blieb sie bis zum Idle-Reaper
  liegen und belegte das Limit pro Benutzer). Einen weitergeleiteten Handshake, der dort auf `ErrNotLeader`
  läuft, beantwortet die Gegenseite als „not ready“, und er geht erneut hinaus. Wiederholt wird nur eine Antwort
  mit dem Kopf `X-Quackmux-Not-Ready: 1`, nicht schon der Text. Bedient die haltende Replika selbst, während ein
  Request noch in der Weiterleitung wartet, bedient sie ihn selbst. `HEARTBEAT`/`DISCONNECT` eigener Sessions
  leitet sie weiter, sobald eine andere Replika bedient, mit höchstens 1 s bis zur eigenen Antwort; ein
  `DISCONNECT`, dessen Query das Zeitlimit noch abbrechen muss, bleibt lokal; solange eines weitergeleitet
  wird, warten Requests der Session, die die Replika vorher angenommen hat (`queryLimits.relayDisconnect`,
  seit 0.3.1: vorher konnten sie in dieser Zeit noch an die Engine gehen). Das Zeitlimit bricht im Drain
  Queries über ihre `query_uuid` ab (`DrainFence`). Neues Ergebnis `relay_failed` statt `held_timeout`, wenn
  die Weiterleitung aus einem anderen Grund als der Zeit scheitert; ein gehaltener Handshake, der aufgibt, zählt
  in `quackmux_connect_failures_total{reason="not_ready"}`.
* **Zaun ohne HA (NHA-4):** Ab dem SIGTERM schließt auch ein Gateway ohne HA keine Sessions mehr, beendet keine
  Engines und startet keine; nur Keep-Alives für Sessions mit laufenden Requests gehen weiter. Sonst konnte ein
  auslaufender alter Prozess Sessions schließen oder Engines beenden, die der neue schon bediente.
* **Geprüft:** Unit-Tests (`go test ./...`, auch `-race`) und kind (`test/e2e/kind/ha.sh`, Kubernetes 1.37,
  kube-proxy), zweimal, vor und nach den Review-Fixes: Ein Client, der ohne Pause fragt, sah beim Löschen des
  Leaders (h2, 131 und 145 Queries), beim `kubectl rollout restart` (h4, 334 und 344 Queries) und bei der
  Eviction (h5, 148 und 138 Queries) keinen Fehler; die langsamste Antwort brauchte 1,1–3,8 s (die Zeit, in der
  der alte Leader hält; 3,8 s unter zusätzlicher CPU-Last auf dem Host). Der Service hatte nie keinen
  bedienenden Endpunkt. Eine Query von etwa einer Minute über das Löschen des Leaders hinweg (h7) und ein
  `ATTACH`, dessen Engine beim Löschen noch startete (h8, keine zweite Engine), kamen durch; ein Follower leitet
  einen direkt verbundenen Client an den Leader weiter (h1).

Offen:

1. **Nicht in kind geprüft:** `kubectl drain` eines Nodes (das kind-Cluster hat nur einen; die Eviction in h5
   deckt den Leader ab) und die Überlappung ohne HA (NHA-4, Overlay `dev`; nur Unit-Tests).
2. **Mehr Nodes und echte Last:** Die Messungen stammen aus einem kind-Cluster mit einem Node. Auf einem
   Cluster mit mehreren Nodes und einem Client außerhalb sind die Zeiten bis kube-proxy aufholt länger; dann
   zählt `ha.deregistrationDelay` (siehe Punkt 3).
3. **Auf dem Ziel-CNI prüfen:** Ob der Rückfall auf beendete Endpoints auch mit Cilium oder Calico eBPF statt
   kube-proxy greift, ist ungeprüft. Ebenso ein externer Load Balancer mit `externalTrafficPolicy: Local` (seine
   Health-Checks entscheiden; eventuell braucht er ein längeres `ha.deregistrationDelay`, etwa 30 s).
4. **Gemischte Versionen:** Der erste Rollout von 0.2.x führt noch der alte Leader aus (alte Reihenfolge, alte
   Follower entfernt der Rollout vorher; Requests, die den alten Leader noch erreichen, bekommen `shutting down`).
   Die Release-Notes von 0.3.0 sagen das („Update von 0.2.0“).
5. **Kleinigkeiten im Code**, beim nächsten Anfassen: `PeerFinder.Invalidate` wird nirgends aufgerufen
   (ein Nachfolger, an den die Weiterleitung scheitert, bleibt bis zu 1 s im Cache).
6. **Aus dem Entwurf nicht umgesetzt:** ein Service über alle Replikas (auch ein Absturz wäre dann nur eine
   Verzögerung), ein eigener Port für die Weiterleitung, die Übergabe der Session-Tabelle an den Nachfolger.

## Bekannte Grenzen

1. **Verwaiste Backend-Verbindungen nach einem Gateway-Neustart** (`engine.closeOrphanedConnections`, Default an,
   bei `static` aus): Das Gateway schließt Verbindungen toter Clients erst, wenn ihre Engine-Lease abgelaufen ist,
   mit den Defaults gut eine Stunde nach der Übernahme; so trifft es nie einen lebenden Client. Gehärtete Engines
   räumt es nur mit der Makro-Variante `quackmux_authorize_listing` auf (sie zeigt jeder Session die
   Verbindungs-IDs, passt also nur, wenn allein das Gateway den Engine-Port erreicht). Engines mit mehr als 2048
   Verbindungen räumt es nicht auf (`quack_active_connections()` von DuckDB v2.0.0 scheitert dann).
2. **Persistente Daten pro Engine-Schlüssel** (`persistence` im Profil, ein PVC je Schlüssel, nie zwei Engines
   eines Schlüssels gleichzeitig): Ein erzwungenes Löschen eines Pods, ein Node-Ausfall, ein eigener Scheduler
   und mit HA ein Restfenster von Sekunden umgehen die Prüfungen des Gateways; dann schützen nur
   `ReadWriteOncePod` und die Dateisperre von DuckDB. `kubectl delete -k` löscht mit dem Namespace alle Claims.
   Alles in `deploy/kubernetes/README.md`, „Persistente Daten“.
3. **HA:** Alle gesunden Replikas sind ready, nur der Leader bekommt Quack-Traffic (Label `quackmux.io/leader=true`,
   der Service von `overlays/ha` wählt es aus). Eine geordnete Übergabe (Rollout, Löschen, Evakuierung) soll seit
   der make-before-break-Übergabe ohne Lücke ablaufen; das setzt den Rückfall von kube-proxy ≥ 1.28 auf
   beendete, noch bedienende Endpoints voraus und ist in kind gemessen (siehe
   „Make-before-break-Übergabe“ oben). Ohne den Rückfall bleibt die Lücke von bis 0.2.x (gemessen 0,4–3,6 s ohne Endpunkt; Requests
   darin scheitern mit „Could not connect to server“ und laufen nicht). Nach einem eingefrorenen oder
   abgestürzten Leader übernimmt der Follower nach 15–20 s (in kind gemessen); Requests, die in dieser Zeit
   einen Follower erreichen, hält er bis `ha.handoverTimeout` (20 s) an, alle anderen scheitern. Eigene Services,
   die Quack-Traffic routen, sollten denselben Selector haben (sonst leiten Follower weiter, ein Weg mehr). Der
   erste Rollout von 0.2.x läuft noch nach dem alten Ablauf. Alles in `deploy/kubernetes/README.md`,
   „Hochverfügbarkeit“.
4. **Härtung geteilter Engines** (`postStartSQL` mit `enable_external_access = false` und
   `lock_configuration = true`, dazu das Makro `images/engine/authorize.sql`): Das Makro ist eine Textprüfung
   (Deny-Liste) und trennt keine Daten. Sessions einer Engine teilen Datenbanken und Spill-Dateien, Zugangsdaten
   in ATTACH-URLs oder View-Definitionen aus dem Init-SQL sind über den Katalog lesbar, und eine gehärtete Engine
   lädt keine Extensions mehr nach. Ohne Härtung kann jede Session `quack_stop(…)` aufrufen und das Engine-Token
   lesen. Alles in `deploy/kubernetes/README.md`, „Härtung geteilter Engines“.
5. **Die Schwärzung im Audit-Log ist eine Heuristik** (Schlüsselwörter wie `secret`, `passw`, `token`, URLs mit
   Passwort). Das Audit-Log bleibt vertraulich.
6. **Spill-Platz:** Die mitgelieferten Engine-Größen begrenzen ihn (`settings.max_temp_directory_size` gleich dem Doppelten
   von `limits.memory`, `resources.limits.ephemeral-storage` 2 GiB darüber, kleine Requests). Die Grenze von DuckDB
   hält nur, solange keine Session sie per `SET GLOBAL` verschiebt (dagegen `lock_configuration`); darüber räumt das
   Kubelet die ganze Engine. Die kleinen Requests überbuchen die Platte des Nodes, und ein Node mit weniger freiem
   Platz als die Grenze läuft voll, bevor sie greift. Alles in `deploy/kubernetes/README.md`, „Plattenplatz für
   Auslagerungen“.
7. **Query-Zeitlimit** (`limits.queryTimeout`, Default aus): Das Gateway bricht eine Query ab, sobald nach dem Limit
   ein Request für sie auf die Engine wartet. Eine beantwortete Query, deren Ergebnis niemand abholt
   (`inline_rows 0`, die späteren Anweisungen eines PREPARE mit mehreren Anweisungen), kann auf der Engine
   weiterlaufen; der DuckDB-Client holt sein Ergebnis ab und bleibt unter der Uhr. Eine harte Grenze setzt
   `SET GLOBAL max_execution_time` mit `lock_configuration` im `initSQL`; mit `catalogViews` gehört
   `lock_configuration` ins `postStartSQL`
   ([deploy/kubernetes/README.md](../deploy/kubernetes/README.md#ungelöste-tabellen-als-views-catalogviews)). Alles
   in [docs/design.md](design.md), Abschnitt 5.3.
8. **Helm-Chart:** Ein Gateway pro Namespace. Erzeugte Secrets und die Prüfungen beim Umstieg auf HA beruhen auf
   `lookup`: `helm template`, `--dry-run=client` und GitOps-Werkzeuge erzeugen die Secrets bei jedem Rendern neu
   (dort `existingSecret` nehmen), und `helm rollback`, `--atomic` und Argo CD prüft das Chart über `ha.enabled`
   hinweg nicht. Alles in [deploy/helm/quackmux/README.md](../deploy/helm/quackmux/README.md).
9. **Widerruf:** Mit `auth.mode: static` beendet eine Änderung der Token-Datei offene Sessions (entfernte oder
   gesperrte Benutzer, entfernte oder abgelaufene Tokens, die Gruppe einer `GROUP`-Session verlassen), mit
   `auth.mode: jwt` nicht: Dort laufen Sessions weiter, mit `auth.jwt.closeSessionsAtExpiry` bis zum `exp` des
   Tokens (außer nach einer Übernahme). Eine geänderte Policy gilt in beiden Modi nur für neue Sessions. Ein nur
   entferntes Token kann nach einem Failover zurückkommen, wenn das `DISCONNECT` scheiterte; sicher sperrt
   `disabled: true`. Alles in [docs/design.md](design.md), Abschnitte 8 und 10.
10. **Gateway und Engines sprechen unverschlüsseltes HTTP** (Provider `kubernetes` und `process`): Engine-Token,
    SQL und Ergebnisse gehen im Klartext durch das Pod-Netz. Gegen Mitlesen auf den Nodes hilft nur ein
    Service-Mesh mit mTLS oder ein CNI mit Verschlüsselung. Alles in `deploy/kubernetes/README.md`, „Härtung
    geteilter Engines“.
11. **Selbstabschaltung ohne Gateway** (`engine.gatewayTimeout`): Eine Engine stoppt sich auch, wenn das Gateway
    lebt, die Deadline aber nicht verlängern kann (API-Server länger als etwa `gatewayTimeout` minus eine
    Verlängerungsrunde nicht erreichbar, kein Leader), und vergleicht die Deadline mit der Uhr ihres Nodes (Gateway
    und Nodes brauchen NTP; das Gateway warnt ab 1 min Abweichung zum API-Server). Ältere oder eigene Images ohne
    die Prüfung ignorieren sie, Sidecars halten den Pod am Leben. Kein Ersatz für das Aufräumen bei der
    Deinstallation. Alles in `deploy/kubernetes/README.md`, „Engines ohne Gateway“.
12. **Kataloge einschränken geht nur über die Identität:** DuckDB kann einen Iceberg-Katalog beim `ATTACH` nicht auf
    Namespaces begrenzen, und das Gateway filtert keinen Katalog-Traffic. Jede gelistete Tabelle, die die Engine
    nicht laden kann, lässt jedes Quack-`ATTACH` scheitern. Die Identität eines Profils nutzt jeder SQL-Benutzer
    seiner Engines, und gehärtete Engines können `credential_chain`-Credentials nicht erneuern. In einer
    ungehärteten Engine liest jede Session per `getenv()` auch ein Client-Secret aus dem `initSQL`; gehärtete
    Engines erreichen einen REST-Katalog nur mit seiner URL in `allowed_directories`. Alles in
    `deploy/kubernetes/README.md`, „Kataloge pro Profil einschränken“.
13. **Der Schleifenschutz fängt Versehen ab, keine Absicht:** Eine Session kann mit `CLIENT_ID '…'` im `ATTACH`
    oder `SET quack_default_client_id` eine andere Kennung senden. Engines, die ein älteres Gateway gestartet hat,
    sind erst nach ihrem Ersatz geschützt, statische Engines nur mit `QUACK_CLIENT_ID` in ihrer Umgebung. Gewollte
    Verbindungen zu einem Gateway brauchen `CLIENT_ID '…'` im `ATTACH`. Alles in
    `deploy/kubernetes/README.md`, „Engines, die ein Gateway anhängen“.

## Nächste Schritte (priorisiert)

Erledigt seit dem 2026-11-21: CI und Release mit GitHub Actions (`.github/workflows`, [docs/releasing.md](releasing.md)),
der HA-Test nächtlich in CI, PVCs pro Engine-Schlüssel (`persistence`, kind-Szenarien k5–k8 und h6), HA mit
allen Replikas ready (Leader-Label, `ha.deregistrationDelay`, kind-Szenarien h1–h5 und h4b), die Härtung
geteilter Engines (`postStartSQL`, Autorisierungs-Makro mit 224 Testfällen im Selbsttest des Images; dabei
zwei Lecks im Engine-Image geschlossen: das Engine-Token über `FROM _` und Befehle über `/proc/self/fd/0`),
ein optionales Zeitlimit pro Query (`limits.queryTimeout`, CANCEL auf der Engine, Compose-Szenario h), das
Aufräumen verwaister Verbindungen nach einem Neustart (`engine.closeOrphanedConnections`, Compose-Szenario k), die
TLS-Doku für Clients ([docs/tls.md](tls.md), Compose-Szenario l), Spill-Grenzen in den mitgelieferten Profilen,
das Helm-Chart (`deploy/helm/quackmux`), die Lizenz (Apache 2.0, `LICENSE` und `NOTICE`; Lizenzen Dritter in den
Release-Archiven und unter `/licenses` in den Images) und das Release 0.1.0.

In 0.1.1, aus einer Security-, Performance- und Bug-Analyse nach 0.1.0: Eine Änderung der Token-Datei beendet offene
Sessions (`auth.mode: static`), optional enden JWT-Sessions bei `exp` (`auth.jwt.closeSessionsAtExpiry`); ein Benutzer
belegt höchstens einen Anteil des Pufferbudgets (`server.upstream.maxBufferedBytesPerUser`); ein gescheitertes
`DISCONNECT` an die Engine wird wiederholt; der Admin-Port begrenzt Lese- und Idle-Zeiten; bis zu 256
Idle-Verbindungen pro Engine (`server.upstream.maxIdleConnsPerEngine`); ein Lesepuffer pro Engine-Antwort aus einem
Pool (etwa 20 % weniger CPU und 60 % weniger Allokation pro Request); unbekannte Nachrichtentypen zählen unter einem
Metrik-Label; Tests für den JWT-Authenticator und Fuzz-Tests für alle Decoder; `govulncheck` in CI und nachts,
Dependabot, `make tidy-check`; gebaut mit Go 1.26.11 und `golang.org/x/net` v0.63.0 (die Binaries von 0.1.0 hatten Go
1.26.5, Binaries und Image `x/net` v0.59.0, beide mit Schwachstellen).

In 0.2.0 ([Release-Notes](releases/0.2.0.md)): fünf Engine-Größen `xs` bis `xl` in der mitgelieferten Konfiguration (Speicher-Request gleich Limit,
kein CPU-Limit, `l` und `xl` nur für `user` und `connection`), Vererbung zwischen Profilen (`profileDefaults`,
`extends`, Regeln wie beim Merge der Helm-Werte), Grenzen pro Profil (`profiles.<name>.maxEngines`,
`maxEnginesPerUser`; erbende Profile wie `large` teilen sich das Budget des Profils, das die Grenze setzt; auslaufende
Engines zählen nicht pro Benutzer), Warnungen von `validate` zu Größen, die nicht zu ihren Ressourcen passen, und
kind-Szenario k9
([Issue #16](https://github.com/lldeters/quack-multiplexer/issues/16)). Dazu `profiles.<name>.resetOnIdle`
([Issue #15](https://github.com/lldeters/quack-multiplexer/issues/15), Option B): Das Gateway listet die Datenbanken
einer neuen Engine (Pod-Annotation `quackmux.io/baseline-databases`) und löst nach ihrer letzten Session, was Sessions
angehängt haben, etwa lazy angehängte Iceberg-Kataloge, an denen jedes spätere Quack-`ATTACH` scheitert; scheitert
das, endet die Engine (`quackmux_engine_resets_total`, kind-Szenario k10, Makro-Fälle r01/r02).

Danach: **Engines ohne Gateway stoppen sich selbst** (`engine.gatewayTimeout`, Default 2 h, mindestens 5 min, `0` aus;
pro Profil `profiles.<name>.gatewayTimeout`). Das Gateway setzt beim Start einer Engine die Pod-Annotation
`quackmux.io/gateway-deadline` und verlängert sie als Leader regelmäßig (alle `gatewayTimeout`/12, 1–10 min, eigener
API-Client mit eigener Rate); die Engine liest sie über die Downward-API-Datei `/var/run/quackmux/gateway/deadline`
und endet nach Ablauf geordnet mit Exit-Code 0 und der Meldung `gateway deadline passed at …`. Bisher liefen Engines
nach dem Ende des Gateways (Deinstallation, gelöschtes Deployment) unbegrenzt weiter. Metriken
`quackmux_engine_deadline_renewals_total` und `quackmux_engine_deadline_min_remaining_seconds`, Grund `expired` in
`quackmux_engines_terminated_total` (abgelaufene Engines zählen einmal pro Pod), Selbsttest des Images und
kind-Szenario k11. Runden beginnen im festen Abstand ab Rundenbeginn; dauert eine länger, warnt das Gateway. Der
Error „mehr als die halbe Frist verstrichen“ kommt erst ab der zweiten Runde eines Leaders (nach einem Ausfall wären
sonst alle Engines betroffen). `validate` nennt den kürzesten sicheren Wert (mit Defaults 68 min). Begründung des Defaults und
Rollback in `deploy/kubernetes/README.md`, „Engines ohne Gateway“, Alternativen in [docs/design.md](design.md),
Abschnitt 7.

Dazu **Kataloge pro Profil einschränken** ([Issue #17](https://github.com/lldeters/quack-multiplexer/issues/17)):
Doku mit eigenem ServiceAccount pro Profil, IAM-Policy und Lake-Formation-Grants für Glue, einem generischen
REST-Katalog und einer Prüfung vor dem Rollout (`deploy/kubernetes/README.md`, „Kataloge pro Profil einschränken“),
ein Beispielprofil in `examples/config.kubernetes.yaml`, Einträge in der Fehlersuche und zwei Warnungen von
`validate` (Iceberg-`ATTACH` ohne `TABLE_RESOLUTION 'eager'`; `credential_chain` zusammen mit
`enable_external_access = false`). Das Verhalten von DuckDB v2.0.0 (iceberg `4c0c0874c4`) ist gegen einen
Test-Katalog mit Iceberg-REST-API gemessen: Das eager `ATTACH` beim Start lädt keine Tabellen, das erste Auflisten
lädt sie; nicht ladbare Tabellen (404, 403) werden zu `UNKNOWN`-Platzhaltern, an denen jedes Quack-`ATTACH`
scheitert, ohne dass das Engine-Log warnt; 403 auf eine Liste ergibt eine leere Liste. Ebenfalls gemessen: Nach
`enable_external_access = false` scheitert das Auflisten eines REST-Katalogs, außer seine URL steht in
`allowed_directories`; dann gehen Auflisten und Token-Erneuerung weiter, `getenv()` bleibt gesperrt. Den Feature-Request an
duckdb-iceberg gibt es als Entwurf ([docs/upstream/duckdb-iceberg-namespace-filter.md](upstream/duckdb-iceberg-namespace-filter.md)).

Dazu der **Schleifenschutz** (Issue #15, Aufgabe 4): Hängt eine Session über ihre Engine ein quackmux-Gateway an
(`ATTACH 'quack:…'` in `remote.query`, auch über den Ingress), landete die Verbindung bisher wieder auf einer
Engine, mit demselben Token auf derselben. Gemessen in kind: Das `ATTACH` gelang still, die Engine listete jede
Tabelle doppelt und hielt eine Session zu sich selbst, blieb also belegt (Idle-Timeout und `resetOnIdle` greifen
erst, wenn `session.idleTimeout`, Default 6 h, diese Session schließt). Jetzt setzen die Provider `kubernetes` (beim Launch, außerhalb des Spec-Hashs) und `process`
`QUACK_CLIENT_ID=quackmux-engine:<Engine-ID>`; DuckDB schickt den Wert als `client_id` mit, und das Gateway lehnt
solche Verbindungen vor der Authentifizierung ab (`Permission Error: quackmux: connections from quackmux engines are
refused: …`, Metrik `quackmux_connect_failures_total{reason="loop"}`, Compose-Szenario m, kind-Szenario k12). Kein
Sicherheitsmechanismus: `CLIENT_ID '…'` im `ATTACH` oder `SET quack_default_client_id` umgeht ihn; statische
Engines brauchen die Variable selbst. Doku in `deploy/kubernetes/README.md`, „Engines, die ein Gateway anhängen“,
verworfene Alternativen in [docs/design.md](design.md), Abschnitt 4.1.

In 0.3.0 ([Release-Notes](releases/0.3.0.md)): die make-before-break-Übergabe mit Halten und Weiterleiten zwischen den
Replikas (oben; `ha.handoverTimeout`, Kopf `X-Quackmux-Relay`, Ausgänge `relayed`, `relay_failed`, `held_timeout`,
kind-Szenarien h1–h8) und der Drain ab dem Schließen des Listeners (`server.drainTimeout`, mit HA Default 9 min,
`server.shutdownTimeout` als veralteter Name; Grace-Period in `overlays/ha` 600 s, im Chart berechnet, mit HA 580 s;
Warnungen über den 600 s des Cluster-Autoscalers und für lange Drains ohne HA), dazu der Zaun ohne HA (NHA-4) und eine
Startsperre vor jedem Engine-Start. Clients wählen Speicher und CPU ihrer Engine pro Verbindung, wo ein Profil es
erlaubt (`profiles.<name>.sizing`, Token-Optionen `memory` und `cpu`, die Größe als Teil des Engine-Schlüssels,
kind-Szenario k13). Für eigene Profile mit Setup-SQL gibt es eine Anleitung (`deploy/kubernetes/README.md`, „Eigene
Profile mit Setup-SQL“), eine Warnung von `validate` vor Extensions, die das Standard-Image nicht hat, und das
Engine-Image `2.0.0-0.3.0`, das den gescheiterten Schritt eines Starts nennt. Der Session-Key lässt sich ohne
Unterbrechung wechseln (`server.previousSessionKeyFiles`; Golden-Tests halten die IDs von 0.2.0 fest). Gebaut mit Go
1.26.12 und `golang.org/x/net` v0.64.0 (GO-2026-7049, -7051, -7052); `golang-jwt/jwt` 5.4.0 lehnt JWTs mit
Zeilenumbruch ab.

Ebenfalls in 0.3.0: **ungelöste Tabellen als Views** (`profiles.<name>.catalogViews`, Issue #15, Option G): Die
Autorisierungsfunktion der Engine erkennt die Katalogabfrage des Quack-Clients und liefert ihm Tabellen mit
`UNKNOWN`-Platzhalter als Views. Damit scheitern weder parallele noch spätere Quack-`ATTACH`s an lazy angehängten
oder nicht ladbaren Iceberg-Tabellen, noch das Neuladen der anhängenden Session nach eigenem DDL. Das Gateway rendert
Makros und Funktionswahl ins `initSQL` (kein neues Engine-Image), `validate` warnt bei Kombinationen, mit denen die
Engine nicht startet oder die Variante mit Views verliert (auch über `QUACKMUX_*_SQL_FILE`), und
`quackmux_catalog_queries_total` meldet Client-Versionen, deren Abfrage unbekannt ist.
Analyse, Optionen und Laborergebnisse in [docs/iceberg-lazy-catalogs.md](iceberg-lazy-catalogs.md), Betrieb in
`deploy/kubernetes/README.md`, „Ungelöste Tabellen als Views“.

In 0.3.1 ([Release-Notes](releases/0.3.1.md)): eine Fehlerbehebung der Übergabe. Leitet der alte Leader ein
`DISCONNECT` einer Session mit Query-Zeitlimit an den Nachfolger weiter, warten Requests der Session, die er vorher
angenommen hat, bis es durch ist (`queryLimits.relayDisconnect`, oben); vorher konnten sie in dieser Zeit die
Engine erreichen und dort an ihrem Limit vorbei weiterlaufen. Die Tests des Gateways warten auf die Fake-Engine
(`quacktest.Server.Handling`, `HasStatement`, `Arriving`) statt auf `Gateway.InFlight`. Sonst wie 0.3.0, auch Go
1.26.12 und die Abhängigkeiten.

1. **Engine-Größen nachziehen:** Den Übergang von `default` und `large` erklären die Release-Notes von 0.2.0
   und `deploy/kubernetes/README.md`, „Übergang von `default` und `large`“. Offen aus dem Issue: die Node-Größen des Zielclusters, wer `xl` nutzen darf (`allowedGroups`) und
   wann `default` und `large` aus der mitgelieferten Konfiguration fallen.
2. **Lazy angehängte Kataloge** ([Issue #15](https://github.com/lldeters/quack-multiplexer/issues/15)): Option B
   ist umgesetzt, getestet mit einer `:memory:`-Datenbank. Gegen einen Test-Katalog gemessen (siehe oben): Eager
   verzögert den Engine-Start nicht, ein eigener `startupTimeout` für Option A ist also unnötig; an fremden
   Tabellen scheitert nicht das `ATTACH`, sondern jedes Quack-`ATTACH` (Issue #17). Offen: Dauer des ersten
   Quack-`ATTACH` gegen Glue im Zielcluster, Option D und ob auch Secrets aus Sessions entfernt werden sollen
   (heute nicht). Aufgabe 4 (Schleifenschutz) ist umgesetzt und mit 0.2.0 ausgeliefert. Option G (`catalogViews`)
   ist umgesetzt, ohne Iceberg automatisch im Compose-Szenario `n` und mit Iceberg im Labor gegen einen
   Iceberg-REST-Katalog geprüft. Offen dazu: `n` und kind-Szenario `k14` mit Iceberg als automatische Tests,
   der Feature-Request an duckdb-quack
   ([docs/upstream/duckdb-quack-unbindable-tables.md](upstream/duckdb-quack-unbindable-tables.md)) und die
   Messungen M1 bis M5 aus der Analyse im Zielcluster.
3. **Kataloge pro Profil** ([Issue #17](https://github.com/lldeters/quack-multiplexer/issues/17)): Die Doku ist
   fertig, die Glue-Beispiele folgen der AWS-Doku. Offen und nur mit einem AWS-Konto zu prüfen: eine eingeschränkte
   Identität im Zielcluster (eager `ATTACH`, `information_schema.tables` und ein Quack-`ATTACH` zeigen nur die
   freigegebenen Namespaces) und ob der Iceberg-REST-Endpoint von Glue fremde Namespaces und Tabellen herausfiltert
   oder mit 403 ablehnt, je für IAM und Lake Formation (Tabelle in „Filtern oder Fehler?“ danach anpassen). Den
   Feature-Request aus [docs/upstream/duckdb-iceberg-namespace-filter.md](upstream/duckdb-iceberg-namespace-filter.md)
   einreichen und in der Doku verlinken.
4. **Upstream-Bug in client-go einreichen:** Der Entwurf liegt in
   [docs/upstream/client-go-leaderelection-release.md](upstream/client-go-leaderelection-release.md) (ein
   Leader, der nach einer Pause aufwacht, gibt die Lease des neuen Leaders frei; quackmux umgeht das schon).
5. Optional:
   * TLS-Zertifikat ohne Neustart neu laden (das Gateway liest `server.tls` nur beim Start). Gepinnte Clients
     (`ssl_fingerprint`) haben 30 s `http_timeout` nur mit geladenem httpfs, sonst 300 s; statt eines Warm-Pools
     hilft `SET GLOBAL http_timeout = 86400` vor dem `ATTACH` ([docs/tls.md](tls.md)).
   * Das Helm-Chart zusätzlich als OCI-Artefakt auf GHCR veröffentlichen (bisher hängt es am GitHub-Release), und
     `helm.sh` in CI auch mit Helm 4 laufen lassen (lokal grün).
   * Eine Sperre im Gateway gegen zwei Gateways beim Rollback über `ha.enabled` hinweg (etwa: auch ein Gateway
     ohne HA hält die Lease); das Chart kann das nicht prüfen.

## Arbeiten im Repo

```bash
go build ./... && go vet ./... && go test ./... -count=1
go test -race ./...
go run ./cmd/quackmux validate -config examples/config.local.yaml
make help   # oder Makefile ansehen: build, test, docker-engine, docker-gateway, e2e-compose, kind-up/test/down
```

* Die Unit- und Integrationstests brauchen weder Docker noch DuckDB. `internal/proxy/harness_test.go` baut ein
  komplettes Gateway mit Fake-Engines und Fake-Uhr.
* E2E: `test/e2e/compose/run.sh` und `test/e2e/kind/setup.sh` plus `test.sh` (Overlay `dev`), `ha.sh`
  (Overlay `ha`, stellt danach `dev` wieder her) und `helm.sh` (das Chart); Voraussetzungen und Variablen in
  [test/e2e/README.md](../test/e2e/README.md).
  * Hinter einem Proxy oder mit Mirrors reicht `DOCKER_BUILD_FLAGS` Flags an beide `docker build` durch (etwa
    `--network host --build-arg GOPROXY=…`). Das Engine-Image nimmt `DUCKDB_EXTENSION_REPOSITORY` als Build-Arg.
  * Auf Hosts mit cgroup v1 braucht kind eine eigene Clusterkonfiguration (`KIND_CONFIG`, siehe die
    Fehlersuche in test/e2e/README.md).
* Der Quellcode von duckdb-quack liegt unter `https://github.com/duckdb/duckdb-quack`. DuckDB v2.0.0 enthält
  `f96420ed46`; recherchiert wurde an `02c9d4a`, die Nachrichten sind identisch. Der Serializer von DuckDB liegt
  in `duckdb/duckdb@181615215e5e/src/common/serializer/`.

---

**Prompt für die nächste Cloud-Session** (zum Einfügen):

> Lies `docs/HANDOVER.md` und die dort verlinkten Dokumente. Arbeite dann die „Nächsten Schritte“ in der
> angegebenen Reihenfolge ab. Halte dich strikt an die „Harten Randbedingungen“.
> Committe in kleinen Schritten auf einem Feature-Branch und antworte mir auf Deutsch.
