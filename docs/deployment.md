# quackmux im eigenen Kubernetes-Cluster installieren

Schritt-für-Schritt-Anleitung für eine Produktivinstallation mit dem Helm-Chart eines Releases. Zielbild:

* zwei Gateways mit Leader-Election (HA),
* Zugriff von außen über einen L4-Load-Balancer,
* TLS im Gateway,
* Benutzer mit statischen Tokens.

Was ihr davon nicht braucht, lasst ihr in Schritt 6 weg. Kustomize statt Helm steht [am Ende](#kustomize-statt-helm).

Ausführliche Referenz:

* [deploy/helm/quackmux/README.md](../deploy/helm/quackmux/README.md): das Chart
* [deploy/kubernetes/README.md](../deploy/kubernetes/README.md): Betrieb, Verbinden, Härtung, Fehlersuche
* [docs/tls.md](tls.md): TLS und Clients

Die Befehle nennen das Release dieses Stands des Repositorys. Für ein anderes Release nehmt die Anleitung aus
dessen Tag (`https://github.com/lldeters/quack-multiplexer/blob/vX.Y.Z/docs/deployment.md`).

## Inhalt

0. [Vorab entscheiden](#0-vorab-entscheiden)
1. [Voraussetzungen prüfen](#1-voraussetzungen-prüfen)
2. [quackmux-CLI holen](#2-quackmux-cli-holen)
3. [Namespace anlegen](#3-namespace-anlegen)
4. [Tokens erzeugen](#4-tokens-erzeugen)
5. [TLS-Zertifikat bereitstellen](#5-tls-zertifikat-bereitstellen)
6. [Values-Datei schreiben](#6-values-datei-schreiben)
7. [Vorab prüfen](#7-vorab-prüfen)
8. [Installieren](#8-installieren)
9. [Erster Test mit DuckDB 2.0](#9-erster-test-mit-duckdb-20)
10. [Admin-API und Monitoring](#10-admin-api-und-monitoring)
11. [Härtung vor der Freigabe](#11-härtung-vor-der-freigabe)
12. [Laufender Betrieb](#12-laufender-betrieb)
13. [Wenn etwas hakt](#13-wenn-etwas-hakt)

## 0. Vorab entscheiden

| Frage | Empfehlung |
|---|---|
| Helm oder Kustomize | Helm: Es erzeugt Session-Key und Admin-Token selbst. Mit Argo CD siehe Schritt 4. |
| HA | Gleich mit `ha.enabled: true` installieren. Nur so lässt sich das Gateway ohne Unterbrechung ersetzen: Der alte Leader übergibt an einen Nachfolger, bevor er aufhört zu bedienen, leitet Requests bis dahin an ihn weiter (Clients merken nur eine kurze Verzögerung) und wickelt danach seine laufenden Requests ab (bis `server.drainTimeout`, mit HA 9 min), während der Nachfolger schon bedient. Ohne HA ist jeder Rollout eine kurze Unterbrechung (`Recreate`): Das neue Gateway startet erst, wenn das alte fertig ist. Ein späterer Umstieg auf HA braucht ebenfalls eine kurze Unterbrechung. |
| Zugriff | Nur im Cluster oder von außen über einen L4-Load-Balancer (`externalService`). **Kein HTTP-Ingress** davor: Lange Queries und große Uploads scheitern an dessen Timeouts und Body-Limits. |
| TLS | Zertifikat eurer CA bzw. von cert-manager im Gateway. Alternativen: TLS am L4-Load-Balancer, oder ein selbstsigniertes Zertifikat. |
| Auth | Zum Start `static` (Token-Hashes in den Values). JWT (`auth.mode: jwt`), wenn ihr einen IdP anbinden wollt. |
| Daten | Die Engines halten ihre Datenbank im Speicher. Tabellen, die Benutzer anlegen, verschwinden mit der Engine: 30 min nach der letzten Session (`engine.idleTimeout`; bei den Größen `l` und `xl` 15 bzw. 10 min, mit `share_level=connection` sofort), wenn das Gateway sie nach einem Upgrade oder einer Änderung ihres Profils ersetzt, nach einer Räumung. Daten, die bleiben sollen, gehören in einen externen Speicher (S3, ein Katalog wie DuckLake) oder auf ein Volume pro Benutzer (`profiles.<name>.persistence`), siehe [Persistente Daten](../deploy/kubernetes/README.md#persistente-daten). |

## 1. Voraussetzungen prüfen

* **Versionen:** Kubernetes 1.30 oder neuer, kubectl, Helm 3 oder 4.
* **CNI:** Es muss NetworkPolicies durchsetzen (Calico, Cilium …). Sonst erreichen Pods die Engines am Gateway
  vorbei.
* **Platz für Engines auf den Nodes:**

  | Größe | Requests | Limits | Grenzen |
  |---|---|---|---|
  | `xs` | 0,5 CPU, 2 Gi RAM, 1 Gi ephemeral-storage | 2 Gi, 6 Gi | |
  | `s` (Default) | 1 CPU, 4 Gi RAM, 1 Gi ephemeral-storage | 4 Gi, 10 Gi | |
  | `m` | 2 CPU, 8 Gi RAM, 1 Gi ephemeral-storage | 8 Gi, 18 Gi | |
  | `l` | 4 CPU, 16 Gi RAM, 1 Gi ephemeral-storage | 16 Gi, 34 Gi | 8 Engines, 2 pro Benutzer |
  | `xl` | 8 CPU, 32 Gi RAM, 1 Gi ephemeral-storage | 32 Gi, 66 Gi | 4 Engines, 1 pro Benutzer |

  Speicher-Request und -Limit sind gleich, ein CPU-Limit gibt es nicht. Die Profile `default` und `large` sind
  Kopien von `s` und `l` für den Übergang. Wann welche Größe passt und nach welchen Regeln die Werte entstehen:
  [Engine-Größen](../deploy/kubernetes/README.md#engine-größen). Dazu kommen die Limits der Konfiguration: bis zu 4
  Engines pro Benutzer (`limits.maxEnginesPerUser`), insgesamt bis zu 40 (`limits.maxEngines`), gleich welcher
  Größe. Ein Node braucht für eine Engine `xl` 32 Gi freien Speicher und 8 CPU; ohne solche Nodes bleibt sie
  `Pending`, bis `engine.startupTimeout` abläuft (`config.profiles.xl: null` entfernt die Größe). Eine
  ResourceQuota oder LimitRange im Namespace muss das zulassen; eine Quota auf `limits.cpu` verlangt ein CPU-Limit
  je Größe (`config.profiles.<größe>.resources.limits.cpu`).

  **Platte:** Der Scheduler reserviert nur den kleinen Request für ephemeral-storage. Eine Engine, die
  Zwischenergebnisse auslagert, belegt auf der Platte des Nodes aber bis zu `max_temp_directory_size` (das Doppelte
  des Speicher-Limits, bei `s` 8 GiB, bei `xl` 64 GiB). Die Nodes brauchen so viel freien Platz für jede Engine, die gleichzeitig auslagert;
  sonst läuft die Platte voll, und das Kubelet räumt Pods, auch fremde. Wer das ausschließen will, setzt den
  Request auf das Limit
  ([Plattenplatz für Auslagerungen](../deploy/kubernetes/README.md#plattenplatz-für-auslagerungen)).
* **Gateway:** pro Replika Requests 250m CPU und 512 Mi, Limits 2 CPU und 2 Gi. Mit HA zwei Replikas und bei jedem
  Rollout, auch dem `rollout restart` nach einer Zertifikatserneuerung, kurz eine dritte. Nodes und ResourceQuota
  müssen dafür Platz lassen, sonst bleibt der Rollout hängen (Abhilfe: `ha.rollingUpdate` in Schritt 6).
* **Images:** Die Nodes müssen `ghcr.io` erreichen. Die Images sind öffentlich, es braucht kein Pull-Secret.
  * Gateway: `ghcr.io/lldeters/quackmux:0.3.1`
  * Engine: `ghcr.io/lldeters/duckdb-engine:2.0.0-0.3.1`
* **Rechte:** Wer installiert, braucht im Namespace Admin-Rechte. Das Chart liest dabei Deployments, Pods und
  Secrets per `lookup`.

```bash
kubectl version
helm version
```

## 2. quackmux-CLI holen

Das Binary braucht ihr nur lokal, für Tokens und die Prüfung der Konfiguration. Die folgenden Schritte nehmen an,
dass `VERSION` und `CHART` in der Shell gesetzt sind und `quackmux` im `PATH` liegt:

```bash
VERSION=0.3.1
RELEASE=https://github.com/lldeters/quack-multiplexer/releases/download/v$VERSION
CHART=$RELEASE/quackmux-$VERSION.tgz
curl -fsSLO "$RELEASE/quackmux_${VERSION}_linux_amd64.tar.gz"
curl -fsSLO "$RELEASE/SHA256SUMS"
sha256sum --ignore-missing -c SHA256SUMS
tar xzf "quackmux_${VERSION}_linux_amd64.tar.gz"
export PATH="$PWD/quackmux_${VERSION}_linux_amd64:$PATH"
quackmux version
```

Für macOS gibt es `darwin_arm64` und `darwin_amd64`, für Windows `.zip`-Archive. Ohne Download geht es auch über
das Image:

```bash
docker run --rm ghcr.io/lldeters/quackmux:0.3.1 token
```

## 3. Namespace anlegen

Der Namespace gehört nur quackmux:

* Das Gateway darf alle Secrets darin lesen.
* Pro Namespace darf nur ein Gateway laufen.

Helm legt den Namespace nicht selbst an.

```bash
kubectl create namespace quackmux
kubectl label namespace quackmux \
  pod-security.kubernetes.io/enforce=restricted \
  pod-security.kubernetes.io/warn=restricted \
  pod-security.kubernetes.io/audit=restricted
```

## 4. Tokens erzeugen

Pro Benutzer, Gerät oder Job einmal:

```bash
quackmux token
```

Die Ausgabe hat zwei Zeilen:

* `token: …` bekommt der Benutzer, auf einem vertraulichen Weg.
* `sha256: …` kommt in die Values (Schritt 6).

Das Token selbst landet nirgends im Cluster. Für ein vorhandenes Token liefert `quackmux hash-token < datei` das
sha256 (aus stdin, damit es nicht in der Shell-History steht).

### Nur mit Argo CD

Werkzeuge, die mit `helm template` rendern (Argo CD), haben kein `lookup`: Jeder Sync erzeugte einen neuen
Session-Key und beendete damit alle Sessions. Session-Key und Admin-Token deshalb als eigene Secrets anlegen,
z. B. aus eurem Tresor oder so:

```bash
quackmux token | sed -n 's/^token: *//p' > session-key
quackmux token | sed -n 's/^token: *//p' > admin-token
kubectl -n quackmux create secret generic quackmux-session-key-own --from-file=key=session-key
kubectl -n quackmux create secret generic quackmux-admin-token-own --from-file=token=admin-token
rm session-key admin-token
```

In den Values dann zusätzlich:

```yaml
secrets:
  sessionKey:
    existingSecret: quackmux-session-key-own
  adminToken:
    existingSecret: quackmux-admin-token-own
```

Den Admin-Token lest ihr dann aus `quackmux-admin-token-own` statt aus `quackmux-admin-token` (Schritt 10).

Den Release-Namen in der Application festlegen. Argo CD nimmt sonst den Namen der Application, und die Objekte
heißen nach ihm (etwa `quackmux-prod` statt `quackmux`): Dann passen weder die Befehle dieser Anleitung noch der
Service-Name im Zertifikat.

```yaml
spec:
  source:
    helm:
      releaseName: quackmux
```

## 5. TLS-Zertifikat bereitstellen

Das Gateway bekommt ein Secret `quackmux-tls` mit `tls.crt` und `tls.key`. In das Zertifikat gehören:

* der externe Name, z. B. `quackmux.example.com`;
* falls Clients im Cluster verbinden, auch `quackmux.quackmux.svc.cluster.local`.

### Variante A: cert-manager

```yaml
apiVersion: cert-manager.io/v1
kind: Certificate
metadata:
  name: quackmux
  namespace: quackmux
spec:
  secretName: quackmux-tls
  dnsNames:
    - quackmux.example.com
    - quackmux.quackmux.svc.cluster.local   # nur mit eigener CA
  issuerRef:
    kind: ClusterIssuer
    name: euer-issuer
```

Warten, bis das Zertifikat ausgestellt ist: Vorher gibt es das Secret nicht, und die Gateway-Pods blieben in
`ContainerCreating` hängen.

```bash
kubectl -n quackmux wait --for=condition=Ready certificate/quackmux --timeout=15m
kubectl -n quackmux get secret quackmux-tls
```

* **Öffentliche CA:** Eine öffentliche CA wie Let's Encrypt stellt nichts für `.svc.cluster.local` aus. Da kein
  HTTP-Ingress vor dem Gateway steht, braucht sie die DNS-01-Challenge. Clients im Cluster verbinden sich dann
  über den externen Namen (Schritt 9).
* **Erneuerung:** Das Gateway lädt das Zertifikat nur beim Start. Nach jeder Erneuerung ist
  `kubectl -n quackmux rollout restart deployment/quackmux` nötig, z. B. regelmäßig vor Ablauf. Die Sessions
  überleben das.

### Variante B: selbstsigniert, ohne CA

```bash
openssl req -x509 -newkey ec -pkeyopt ec_paramgen_curve:prime256v1 -nodes -days 730 \
  -subj '/CN=quackmux.example.com' \
  -addext 'subjectAltName=DNS:quackmux.example.com,DNS:quackmux.quackmux.svc.cluster.local,DNS:localhost' \
  -keyout tls.key -out tls.crt
kubectl -n quackmux create secret tls quackmux-tls --cert=tls.crt --key=tls.key
```

Die Clients vertrauen dann `tls.crt` per `ca_cert_file` oder pinnen seinen Fingerprint (Schritt 9). Jedes neue
Zertifikat bedeutet einen neuen Pin bei allen Clients, die pinnen; deshalb die lange Laufzeit.

## 6. Values-Datei schreiben

`meine-werte.yaml`:

```yaml
ha:
  enabled: true

users:
  - name: alice
    groups: [analytics]          # die erste Gruppe ist der Default für share_level=group
    tokens:
      - sha256: "<sha256 aus Schritt 4>"
        description: "Laptop"
  - name: etl-bot
    groups: [etl]
    tokens:
      - sha256: "<sha256>"
        description: "nächtlicher Job"
        expires: "2027-12-31T23:59:59Z"

config:
  server:
    tls:
      certFile: /etc/quackmux/tls/tls.crt
      keyFile: /etc/quackmux/tls/tls.key

extraVolumes:
  - name: tls
    secret:
      secretName: quackmux-tls
      defaultMode: 0440
extraVolumeMounts:
  - name: tls
    mountPath: /etc/quackmux/tls
    readOnly: true

externalService:
  enabled: true
  annotations: {}                # Idle-Timeout des Load Balancers hochsetzen, siehe unten
  loadBalancerSourceRanges:
    - 10.0.0.0/8                 # nur eure Client-Netze

networkPolicy:
  adminFrom:                     # Prometheus in einem anderen Namespace an Port 9495
    - namespaceSelector:
        matchLabels:
          kubernetes.io/metadata.name: monitoring
```

Das Chart prüft die Werte gegen sein Schema und lehnt unbekannte Schlüssel ab, nicht aber innerhalb von `config`:
Einen Tippfehler dort findet erst `quackmux validate` (Schritt 7) oder das Gateway beim Start. `config` wird in die
mitgelieferte Konfiguration gemischt: Was ihr nicht nennt, behält seinen Default.

### Idle-Timeout des Load Balancers

Während die Engine rechnet, fließen keine Bytes. Liegt das Idle-Timeout unter der längsten Query, scheitert die
Query mit „Failed to send message“.

* Azure: `service.beta.kubernetes.io/azure-load-balancer-tcp-idle-timeout: "30"` (Minuten).
* Andere Anbieter: die entsprechende Einstellung des Load Balancers, so hoch wie möglich.

### Optional, ebenfalls in `meine-werte.yaml`

```yaml
config:
  limits:
    maxEngines: 20               # an die Größe des Clusters anpassen
    maxEnginesPerUser: 4
  profiles:
    xl: null                     # entfernen, wenn eure Nodes keine 32 Gi frei haben
    l:
      maxEngines: 4              # höchstens 4 Engines der Größe l
```

Eigene Registry statt `ghcr.io`:

```yaml
image:
  repository: registry.example.com/quackmux
imagePullSecrets:
  - name: registry
config:
  profileDefaults:               # gilt für alle Größen
    image: registry.example.com/duckdb-engine:2.0.0-1.2.3   # Kopie von ghcr.io/lldeters/duckdb-engine:2.0.0-0.3.1
    imagePullSecrets: [{name: registry}]
```

Weitere Werte eures Clusters für alle Engines (Service-Account, Labels, Annotationen, `nodeSelector`) gehören
ebenfalls nach `config.profileDefaults`, in eure eigene Werte-Datei im eigenen Git
([Werte erben](../deploy/kubernetes/README.md#werte-erben-profiledefaults-und-extends)).

Das Gateway-Image bekommt in eurer Registry dasselbe Tag wie in `ghcr.io` (`image.tag` ist per Default die
Version des Charts).

Ohne Platz für einen dritten Gateway-Pod (Schritt 1), statt des `ha:`-Blocks oben:

```yaml
ha:
  enabled: true
  rollingUpdate:
    maxSurge: 0
    maxUnavailable: 1
```

Dann geht beim Rollout zuerst ein Pod, und bis sein Ersatz bereit ist, gibt es keinen Standby.

Jeder Schlüssel darf in der Datei nur einmal stehen: Alle Abschnitte gehören unter ein einziges `config:` bzw.
`ha:`.

## 7. Vorab prüfen

Die gerenderte Konfiguration mit dem Binary prüfen, wie das Gateway beim Start:

```bash
helm template quackmux "$CHART" -n quackmux -f meine-werte.yaml --show-only templates/configmap.yaml \
  | yq -r '.data."config.yaml"' > config-gerendert.yaml
quackmux validate -config config-gerendert.yaml
```

Erwartet: `configuration is valid`. `validate` liest die Secret-Dateien nicht.

* `helm template` kennt ohne Cluster die Kubernetes-Version nicht und nimmt die an, gegen die Helm gebaut ist. Das
  Chart verlangt 1.30 oder neuer: Release-Binaries ab Helm 3.15 und Helm 4 passen, ältere Helm-3-Releases und ein
  aus den Quellen gebautes Helm 3 brauchen zusätzlich `--kube-version 1.30.0`.
* `yq -r` funktioniert mit beiden verbreiteten yq-Varianten (Go und Python).

## 8. Installieren

```bash
helm install quackmux "$CHART" -n quackmux -f meine-werte.yaml
kubectl -n quackmux rollout status deployment/quackmux
kubectl -n quackmux get pods -L quackmux.io/leader
kubectl -n quackmux get svc quackmux-external
```

Erwartet:

* Zwei Gateway-Pods, beide `1/1 READY`; einer trägt `quackmux.io/leader=true`.
* `quackmux-external` hat eine `EXTERNAL-IP`. Darauf zeigt euer DNS-Eintrag `quackmux.example.com`.

Logs aller Gateways:

```bash
kubectl -n quackmux logs -l app.kubernetes.io/component=gateway --prefix --tail=50
```

## 9. Erster Test mit DuckDB 2.0

### Schnelltest über Port-Forward

Geht ohne DNS und Load Balancer. Der Pin des Fingerprints funktioniert mit jedem Zertifikat, auch einem von einer
CA.

```bash
kubectl -n quackmux get secret quackmux-tls -o jsonpath='{.data.tls\.crt}' | base64 -d \
  | openssl x509 -noout -fingerprint -sha256 | cut -d= -f2
kubectl -n quackmux port-forward svc/quackmux 9494:9494
```

In einem zweiten Terminal, im DuckDB-2.0-Client:

```sql
INSTALL quack;
LOAD quack;
SET GLOBAL http_timeout = 86400;
CREATE SECRET (TYPE quack, TOKEN '<token von alice>', SSL_FINGERPRINT '<Fingerprint>',
               SCOPE 'quack:localhost:9494');
ATTACH 'quack:localhost:9494' AS lake;
FROM lake.query('SELECT 42');
DETACH lake;
```

* Ohne Pin scheitert `localhost` mit `server.tls` an `Bad Request`: Der Client spricht `localhost` von sich aus per
  HTTP an. Ohne Pin geht es mit CA-Prüfung (`SET GLOBAL ca_cert_file`, siehe unten) und
  `ATTACH 'quack:localhost:9494' AS lake (DISABLE_SSL false)`, wenn `DNS:localhost` im Zertifikat steht (wie in
  Variante B).
* `SET GLOBAL http_timeout` ist mit Pin nötig. Sonst wartet der gepinnte Client auf jeden Request höchstens 30 s,
  sobald im Client-Prozess httpfs geladen ist (etwa für S3), sonst 300 s. Das trifft ein `ATTACH`, das auf den
  Start einer Engine wartet, und jede lange Query.

Das erste `ATTACH` dauert, bis der Engine-Pod läuft, beim ersten Image-Pull länger (Grenze: 3 min). Zusehen:

```bash
kubectl -n quackmux get pods -l app.kubernetes.io/component=engine -w
```

### Von außen mit CA-Prüfung

Der Normalfall für Benutzer:

```sql
SET GLOBAL ca_cert_file = '/pfad/zu/ca.crt';   -- nur bei eigener CA oder selbstsigniert (dann tls.crt)
CREATE SECRET (TYPE quack, TOKEN '<token>', SCOPE 'quack:quackmux.example.com:9494');
ATTACH 'quack:quackmux.example.com:9494' AS lake;
```

* `ca_cert_file` muss mit `GLOBAL` gesetzt sein. Ohne `GLOBAL` scheitern Queries mit größeren Ergebnissen.
* Die Datei ersetzt im Client das CA-Bundle des Systems, auch für S3 und `https://`-Dateien. Braucht der Client
  beides, beide Zertifikate in eine Datei:
  `cat /etc/ssl/certs/ca-certificates.crt ca.crt > bundle.crt`.
* Optionen hängen an das Token, z. B. `'<token>?share_level=connection&profile=l'`.
* Clients im Cluster verbinden sich unter `quackmux.quackmux.svc.cluster.local:9494`, ohne `DISABLE_SSL`. Der Name
  muss dann im Zertifikat stehen (eigene CA), oder sie pinnen es. Mit einer öffentlichen CA über cert-manager taugt
  der Pin nicht: Jede Erneuerung ändert den Fingerprint, und nach dem nächsten Neustart des Gateways scheitern alle
  gepinnten Clients. Dann verbinden sich auch die Clients im Cluster über den externen Namen.

### Von außen mit Pin

Ohne CA-Vertrauen, z. B. mit dem selbstsignierten Zertifikat:

```sql
SET GLOBAL http_timeout = 86400;
CREATE SECRET (TYPE quack, TOKEN '<token>', SSL_FINGERPRINT '<Fingerprint>',
               SCOPE 'quack:quackmux.example.com:9494');
ATTACH 'quack:quackmux.example.com:9494' AS lake;
```

Ein gepinnter Client prüft nur den Fingerprint, weder Hostname noch Ablaufdatum, und sendet keine
`EXTRA_HTTP_HEADERS`: Optionen gehören dann in das Token.

## 10. Admin-API und Monitoring

```bash
kubectl -n quackmux port-forward svc/quackmux 9495:9495
```

In einem zweiten Terminal:

```bash
TOKEN=$(kubectl -n quackmux get secret quackmux-admin-token -o jsonpath='{.data.token}' | base64 -d)
curl -s -H "Authorization: Bearer $TOKEN" http://localhost:9495/api/v1/info
curl -s -H "Authorization: Bearer $TOKEN" http://localhost:9495/api/v1/engines
curl -s -H "Authorization: Bearer $TOKEN" "http://localhost:9495/api/v1/sessions?user=alice"
```

Port 9495 bleibt intern; die NetworkPolicy lässt ihn nur aus dem Namespace und den Peers aus
`networkPolicy.adminFrom` zu.

### Prometheus

Mit HA einen PodMonitor verwenden, keinen ServiceMonitor: Der Service zeigt nur auf den Leader. Das Chart legt ihn
nicht an.

```yaml
apiVersion: monitoring.coreos.com/v1
kind: PodMonitor
metadata:
  name: quackmux
  namespace: quackmux
spec:
  selector:
    matchLabels:
      app.kubernetes.io/name: quackmux
      app.kubernetes.io/component: gateway
  podMetricsEndpoints:
    - port: admin
      path: /metrics
```

Ohne Prometheus Operator: Die Gateway-Pods tragen die Annotationen `prometheus.io/scrape`, `prometheus.io/port`
und `prometheus.io/path`.

Mindestens diese Alarme:

* `max(quackmux_leader_label)` länger als 1 min 0 oder fehlend: Kein Gateway bedient, der Service hat keinen
  Endpunkt.
* Mit HA jeder Anstieg von `quackmux_requests_total{outcome=~"held_timeout|relay_failed"}`: Ein Request wartete
  vergeblich auf ein bedienendes Gateway (`held_timeout`, lief nicht) oder scheiterte beim Weiterleiten
  (`relay_failed`: brach er ab, nachdem er hinausging, kann er gelaufen sein; scheiterte das Weiterleiten vorher,
  etwa an einem anderen TLS-Zertifikat, lief er nicht, und die Meldung sagt das). Bei einer Übergabe sollte keins
  von beiden vorkommen.
* Jeder Anstieg von `quackmux_query_timeouts_total{result="failed"}`: Eine Query lief über ihr Zeitlimit und
  konnte nicht abgebrochen werden.
* Auffällig steigende `quackmux_auth_failures_total`.

### Audit-Log

Jede Query steht als JSON-Zeile in den Gateway-Logs (`"component":"audit"`), Statements mit Zugangsdaten ohne
ihren Text. Mit HA schreibt jeder Leader seine eigenen Zeilen, und sie gehen mit den Pods verloren: in eure
Log-Sammlung übernehmen und vertraulich behandeln.

```bash
kubectl -n quackmux logs -l app.kubernetes.io/component=gateway --prefix --tail=-1 | grep '"component":"audit"'
```

## 11. Härtung vor der Freigabe

* **Share-Level:** `user` (Default, eine Engine pro Benutzer) oder `connection` für Benutzer, die einander nicht
  trauen. Auf einer geteilten Engine (`group`, `server`) sieht jeder die Daten und Secrets der anderen. Dafür gibt
  es gehärtete Profile, siehe „Härtung geteilter Engines“ in `deploy/kubernetes/README.md`. Welche Share-Levels
  ein Profil erlaubt, regelt `profiles.<name>.allowedShareLevels`.
* **Egress der Engines:** Per Default erreichen sie den ganzen Cluster und das Internet; gesperrt ist nur der
  Metadata-Dienst der Cloud. Jeder SQL-Benutzer kann von dort HTTP-Requests schicken. `networkPolicy.engineEgress`
  auf das beschränken, was gebraucht wird, etwa euren S3-Endpunkt und DNS.
* **`loadBalancerSourceRanges`** auf die Client-Netze beschränken.
* **Gateway und Engines** sprechen im Namespace unverschlüsseltes HTTP, mit Engine-Token, SQL und Ergebnissen im
  Klartext. Wenn das in eurem Bedrohungsmodell zählt: Service-Mesh mit mTLS oder CNI-Verschlüsselung (WireGuard).
* **Tokens:** eines pro Gerät oder Job, mit `description` und `expires`.

## 12. Laufender Betrieb

### Benutzer ändern

`users` in `meine-werte.yaml` anpassen, dann:

```bash
helm upgrade quackmux "$CHART" -n quackmux -f meine-werte.yaml
```

Das gilt ohne Neustart nach etwa einer Minute.

* **Sicher sperren:** `disabled: true` am Benutzer. Das beendet auch seine offenen Sessions.
* Nur das Token zu entfernen beendet die Sessions, die das laufende Gateway selbst geöffnet hat, nicht aber
  solche, die es nach einem Neustart oder Failover übernommen hat.

### Upgrade auf ein neues Release

Release Notes lesen, `VERSION` und damit `CHART` auf das neue Release setzen, dann `helm upgrade` wie oben mit
`-f meine-werte.yaml`. **Nie `--reuse-values`:** Neue Defaults des Charts kämen so nicht an. Die Engines ersetzt das
Gateway schrittweise; bestehende Sessions laufen auf der alten Engine höchstens `engine.drainTimeout` (1 h) weiter.

Das Gateway selbst ersetzt ein Rollout so: Der alte Leader gibt die Lease frei, bleibt aber Endpunkt des Service
und hält neue Requests an, bis ein Nachfolger bedient (höchstens `ha.handoverTimeout`, 20 s), und leitet sie dann
an ihn weiter. Danach entfernt er sein Label, leitet noch `ha.deregistrationDelay` (3 s) lang weiter, was ihn
erreicht, und lässt seine laufenden Requests bis zu `server.drainTimeout` (mit HA 9 min) auslaufen; erst danach
endet er. So lange bleibt sein Pod `Terminating`, und kurz laufen drei Gateway-Pods. Clients merken davon nur eine
kurze Verzögerung; der erste Rollout von einem Gateway bis 0.2.x läuft noch nach dessen Ablauf, mit einer kurzen
Lücke ([Hochverfügbarkeit](../deploy/kubernetes/README.md#hochverfügbarkeit-overlaysha)). Die Grace-Period
(`terminationGracePeriodSeconds`) berechnet das Chart aus `config.server.drainTimeout`, `config.ha.handoverTimeout`,
`config.ha.deregistrationDelay` und 2 s für das Entfernen des Labels (mit den Defaults 580 s). Bei mehr als 600 s
warnen `helm install`/`helm upgrade` in ihrer Ausgabe: Der Cluster-Autoscaler beendet Pods auf einem Node, den er
entfernt, nach höchstens 600 s.

Wer das Engine-Image selbst setzt (`config.profileDefaults.image` oder `config.profiles.<name>.image`, etwa mit
eigener Registry), hebt es dort vor dem Upgrade auf das Image des neuen Releases an; das neue Chart ändert diesen
Wert nicht. Beim Upgrade von 0.1.x auf die fünf Engine-Größen:
[Übergang von `default` und `large`](../deploy/kubernetes/README.md#übergang-von-default-und-large).

### Zertifikat erneuert

```bash
kubectl -n quackmux rollout restart deployment/quackmux
```

### Alte ConfigMaps aufräumen

Jede Konfiguration bekommt eine eigene ConfigMap `quackmux-config-<hash>`; Helm lässt die früheren absichtlich
stehen. Nach einem fertigen Rollout alle bis auf die aktuelle löschen:

```bash
kubectl -n quackmux rollout status deployment/quackmux
CONFIG=$(kubectl -n quackmux get deployment quackmux \
  -o jsonpath='{.spec.template.spec.volumes[?(@.name=="config")].configMap.name}')
kubectl -n quackmux delete configmap -l app.kubernetes.io/name=quackmux,app.kubernetes.io/instance=quackmux \
  --field-selector "metadata.name!=$CONFIG"
```

### Deinstallieren

Erst das Gateway stoppen und die Engines löschen, dann deinstallieren. Sonst laufen die Engine-Pods ohne die
NetworkPolicies des Releases weiter.

```bash
kubectl -n quackmux scale deployment/quackmux --replicas=0
kubectl -n quackmux wait --for=delete pod \
  -l app.kubernetes.io/name=quackmux,app.kubernetes.io/component=gateway --timeout=120s
kubectl -n quackmux delete pod -l app.kubernetes.io/component=engine,app.kubernetes.io/managed-by=quackmux
helm -n quackmux uninstall quackmux
```

Secrets und ConfigMaps bleiben danach stehen; ein neues Release desselben Namens übernimmt Session-Key und
Admin-Token. `kubectl delete namespace quackmux` entfernt alles.

## 13. Wenn etwas hakt

| Symptom | Meist |
|---|---|
| Engine-Pod `Pending`, Client: `engine did not become ready in time` | Zu wenig CPU, RAM oder ephemeral-storage, oder eine Quota greift: `kubectl -n quackmux describe pod <engine-pod>`. |
| `ImagePullBackOff` | Registry nicht erreichbar oder Pull-Secret fehlt. |
| Gateway-Pod in `CrashLoopBackOff` | `kubectl -n quackmux logs <pod> --previous`: Konfigurationsfehler, ungültige Benutzerliste. |
| `Authentication failed` | Falscher Hash in `users`, Token abgelaufen, Benutzer `disabled`, oder `SCOPE` passt nicht zum `ATTACH` (Host oder Port). |
| Gateway-Pods bleiben `ContainerCreating`, Event `FailedMount … secret "quackmux-tls" not found` | Das TLS-Secret fehlt; mit cert-manager ist das Zertifikat noch nicht ausgestellt: `kubectl -n quackmux describe certificate quackmux`. |
| `Failed to send message` / `Bad Request` | TLS und HTTP passen nicht zusammen: mit TLS kein `DISABLE_SSL true`; `localhost` (Port-Forward) nur mit Pin oder mit `(DISABLE_SSL false)` und `DNS:localhost` im Zertifikat. Oder das Idle-Timeout des Load Balancers ist zu kurz. |
| `SSL peer certificate or SSH remote key was not OK` | Zertifikat nicht vertrauenswürdig (`ca_cert_file` fehlt oder ohne `GLOBAL`) oder Hostname nicht im Zertifikat. |
| `gateway is not ready: not the leader` | Ein Gateway bis 0.2.x und ein Port-Forward auf einen Follower statt auf `svc/quackmux` (neuere Follower leiten weiter und warnen nur im Log). |
| `gateway is not ready: …; no gateway served within ha.handoverTimeout` | Mit HA bediente binnen `ha.handoverTimeout` kein Gateway, meist weil kein Follower bereit war; der Request lief nicht. Siehe „Fehlersuche“ in `deploy/kubernetes/README.md`. |
| `gateway is not ready: …; relaying the request to the gateway that serves failed (…)` | Mit HA scheiterte das Weiterleiten an das bedienende Gateway, bevor etwas hinausging, etwa weil die Replikas verschiedene TLS-Zertifikate ausliefern; der Request lief nicht. Siehe „Fehlersuche“ in `deploy/kubernetes/README.md`. |
| `quackmux: not permitted: …` | Share-Level, Profil, Subdomain oder Gruppe für den Benutzer nicht erlaubt. |
| `quackmux: could not provide an engine: engine limit reached …` | `limits.maxEngines`, `maxEnginesPerUser` oder `maxStartingEngines` erreicht, oder die Grenzen der Größe (`profiles.<name>.maxEngines`, `maxEnginesPerUser`; die Meldung nennt das Feld, [Grenzen pro Größe](../deploy/kubernetes/README.md#grenzen-pro-größe)); `GET /api/v1/engines` zeigt, wer sie belegt. |

Mit HA zeigt `kubectl logs deployment/quackmux` irgendeinen Pod. Den Leader zeigt:

```bash
kubectl -n quackmux logs -l app.kubernetes.io/component=gateway,quackmux.io/leader=true -f
```

Weitere Fälle: „Fehlersuche“ in `deploy/kubernetes/README.md`.

## Kustomize statt Helm

1. Das Repository auf dem Tag des Releases auschecken: `git checkout v$VERSION`.
2. Die Schritte 3 bis 5 wie oben. Kustomize legt den Namespace zwar selbst an, aber das TLS-Secret braucht ihn
   vorher; `kubectl apply -k` übernimmt den vorhandenen Namespace.
3. Ein eigenes Overlay neben dem Repository anlegen, ohne echte Secrets im Git:

   ```
   meine-umgebung/
   ├── kustomization.yaml
   ├── config.yaml
   ├── service-external.yaml
   ├── tls-patch.yaml
   └── secrets/
       ├── session-key
       ├── admin-token
       └── users.yaml
   ```

   * `secrets/`: wie unter [Echte Secrets erzeugen](../deploy/kubernetes/README.md#echte-secrets-erzeugen).
     Session-Key und Admin-Token mit `quackmux token | sed -n 's/^token: *//p' > …`, `users.yaml` mit den sha256
     aus Schritt 4 (Format wie `users:` in Schritt 6).
   * `config.yaml`: eine vollständige Kopie von `deploy/kubernetes/overlays/ha/config.yaml`, darin unter `server`
     die drei Zeilen von `tls` einkommentiert. Kustomize mischt nichts in die Datei, das Overlay ersetzt sie ganz.
     Nicht `base/config.yaml` nehmen: Ohne `ha.enabled: true` liefen zwei Gateways ohne Leader-Election. Prüfen:
     `quackmux validate -config meine-umgebung/config.yaml`.
   * `service-external.yaml`:

     ```yaml
     apiVersion: v1
     kind: Service
     metadata:
       name: quackmux-external
       namespace: quackmux
       labels:
         app.kubernetes.io/name: quackmux
         app.kubernetes.io/component: gateway
         app.kubernetes.io/part-of: quackmux
       annotations: {}                  # Idle-Timeout des Load Balancers, siehe Schritt 6
     spec:
       type: LoadBalancer
       externalTrafficPolicy: Local
       loadBalancerSourceRanges:
         - 10.0.0.0/8                   # nur eure Client-Netze
       selector:
         app.kubernetes.io/name: quackmux
         app.kubernetes.io/component: gateway
         quackmux.io/leader: "true"     # nur der Leader bedient
       ports:
         - name: quack
           port: 9494
           targetPort: quack
           protocol: TCP
     ```

   * `tls-patch.yaml`:

     ```yaml
     apiVersion: apps/v1
     kind: Deployment
     metadata:
       name: quackmux
     spec:
       template:
         spec:
           containers:
             - name: gateway
               volumeMounts:
                 - name: tls
                   mountPath: /etc/quackmux/tls
                   readOnly: true
           volumes:
             - name: tls
               secret:
                 secretName: quackmux-tls
                 defaultMode: 0440
     ```

   * `kustomization.yaml`:

     ```yaml
     apiVersion: kustomize.config.k8s.io/v1beta1
     kind: Kustomization
     resources:
       - ../quack-multiplexer/deploy/kubernetes/overlays/ha
       - service-external.yaml
     secretGenerator:
       - name: quackmux-session-key
         behavior: replace
         files: [key=secrets/session-key]
       - name: quackmux-admin-token
         behavior: replace
         files: [token=secrets/admin-token]
       - name: quackmux-users
         behavior: replace
         files: [users.yaml=secrets/users.yaml]
     configMapGenerator:
       - name: quackmux-config
         behavior: replace
         files: [config.yaml]
     patches:
       - path: tls-patch.yaml
       # Nur für Prometheus in einem anderen Namespace: Port 9495 auch von dort.
       - target:
           kind: NetworkPolicy
           name: quackmux-gateway
         patch: |-
           - op: add
             path: /spec/ingress/1/from/-
             value:
               namespaceSelector:
                 matchLabels:
                   kubernetes.io/metadata.name: monitoring
     ```

4. Anwenden und warten:

   ```bash
   kubectl apply -k meine-umgebung
   kubectl -n quackmux rollout status deployment/quackmux
   ```

Danach gelten die Schritte 9 bis 13 sinngemäß, mit diesen Unterschieden:

* **Admin-Token:** aus eurer Datei `meine-umgebung/secrets/admin-token`; das Secret im Cluster trägt einen
  Hash-Suffix im Namen.
* **Änderungen** (Benutzer, Konfiguration, neues Release): Dateien anpassen, dann `kubectl apply -k meine-umgebung`
  statt `helm upgrade`. Für ein neues Release das Repository auf dessen Tag holen und in `config.yaml` das Image
  der Engines (`profileDefaults.image`, oder `profiles.<name>.image`, wo ein Profil ein eigenes setzt) selbst
  nachziehen: Die eigene Kopie ändert kein Release.
* **Alte ConfigMaps und Secrets** mit Hash-Suffix bleiben für `kubectl rollout undo` stehen. Der Befehl aus
  Schritt 12 passt nicht, das Label `app.kubernetes.io/instance` setzt nur Helm
  ([Konfiguration ändern](../deploy/kubernetes/README.md#konfiguration-ändern)).
* **Deinstallieren:** `kubectl delete -k meine-umgebung` löscht den ganzen Namespace, mit Engines und allen
  Daten-Volumes. Wer den Namespace behalten will: „Achtung beim Deinstallieren“ unter
  [Persistente Daten](../deploy/kubernetes/README.md#persistente-daten).
