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
| HA | Gleich mit `ha.enabled: true` installieren. Ein späterer Umstieg braucht eine kurze Unterbrechung. |
| Zugriff | Nur im Cluster oder von außen über einen L4-Load-Balancer (`externalService`). **Kein HTTP-Ingress** davor: Lange Queries und große Uploads scheitern an dessen Timeouts und Body-Limits. |
| TLS | Zertifikat eurer CA bzw. von cert-manager im Gateway. Alternativen: TLS am L4-Load-Balancer, oder ein selbstsigniertes Zertifikat. |
| Auth | Zum Start `static` (Token-Hashes in den Values). JWT (`auth.mode: jwt`), wenn ihr einen IdP anbinden wollt. |

## 1. Voraussetzungen prüfen

* **Versionen:** Kubernetes 1.30 oder neuer, kubectl, Helm 3 oder 4.
* **CNI:** Es muss NetworkPolicies durchsetzen (Calico, Cilium …). Sonst erreichen Pods die Engines am Gateway
  vorbei.
* **Platz für Engines auf den Nodes:**

  | Profil | Requests | Limits |
  |---|---|---|
  | `default` | 1 CPU, 2 Gi RAM, 1 Gi ephemeral-storage | 2 CPU, 4 Gi, 10 Gi |
  | `large` | 4 CPU, 16 Gi RAM, 1 Gi ephemeral-storage | 4 CPU, 16 Gi, 34 Gi |

  Dazu kommen die Limits der Konfiguration: bis zu 4 Engines pro Benutzer (`limits.maxEnginesPerUser`), insgesamt
  bis zu 40 (`limits.maxEngines`). Eine ResourceQuota oder LimitRange im Namespace muss das zulassen.
* **Gateway:** pro Replika Requests 250m CPU und 512 Mi, Limits 2 CPU und 2 Gi. Mit HA zwei Replikas, beim Rollout
  kurz eine dritte.
* **Images:** Die Nodes müssen `ghcr.io` erreichen. Die Images sind öffentlich, es braucht kein Pull-Secret.
  * Gateway: `ghcr.io/lldeters/quackmux:0.1.1`
  * Engine: `ghcr.io/lldeters/duckdb-engine:2.0.0-0.1.1`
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
VERSION=0.1.1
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
docker run --rm ghcr.io/lldeters/quackmux:0.1.1 token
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

* **Öffentliche CA:** Eine öffentliche CA wie Let's Encrypt stellt nichts für `.svc.cluster.local` aus. Da kein
  HTTP-Ingress vor dem Gateway steht, braucht sie die DNS-01-Challenge.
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

Das Chart prüft die Werte gegen sein Schema und lehnt unbekannte Schlüssel ab. `config` wird in die mitgelieferte
Konfiguration gemischt: Was ihr nicht nennt, behält seinen Default.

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
    large: null                  # entfernen, wenn eure Nodes keine 16 Gi frei haben
```

Eigene Registry statt `ghcr.io`:

```yaml
image:
  repository: registry.example.com/quackmux
imagePullSecrets:
  - name: registry
config:
  profiles:
    default:
      image: registry.example.com/duckdb-engine:2.0.0-1.2.3   # Kopie von ghcr.io/lldeters/duckdb-engine:2.0.0-0.1.1
      imagePullSecrets: [{name: registry}]
    large:
      image: registry.example.com/duckdb-engine:2.0.0-1.2.3
      imagePullSecrets: [{name: registry}]
```

Das Gateway-Image bekommt in eurer Registry dasselbe Tag wie in `ghcr.io` (`image.tag` ist per Default die
Version des Charts).

Alle Abschnitte gehören unter einen einzigen `config:`-Schlüssel der Datei.

## 7. Vorab prüfen

Die gerenderte Konfiguration mit dem Binary prüfen, wie das Gateway beim Start:

```bash
helm template quackmux "$CHART" -n quackmux -f meine-werte.yaml --show-only templates/configmap.yaml \
  | yq -r '.data."config.yaml"' > config-gerendert.yaml
quackmux validate -config config-gerendert.yaml
```

Erwartet: `configuration is valid`. `validate` liest die Secret-Dateien nicht.

* Ein aus den Quellen gebautes Helm 3 braucht bei `helm template` zusätzlich `--kube-version 1.30.0`; die
  Release-Binaries von Helm brauchen das nicht.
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
  HTTP an.
* `SET GLOBAL http_timeout` ist mit Pin nötig. Sonst bricht der Client jeden Request nach 30 s ab, auch ein
  `ATTACH`, das auf den Start einer Engine wartet.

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
* Optionen hängen an das Token, z. B. `'<token>?share_level=connection&profile=large'`.
* Clients im Cluster verbinden sich unter `quackmux.quackmux.svc.cluster.local:9494`, ohne `DISABLE_SSL`. Der Name
  muss dann im Zertifikat stehen, oder sie pinnen es.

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
| `Failed to send message` / `Bad Request` | TLS und HTTP passen nicht zusammen: mit TLS kein `DISABLE_SSL`, über `localhost` nur mit Pin. Oder das Idle-Timeout des Load Balancers ist zu kurz. |
| `SSL peer certificate or SSH remote key was not OK` | Zertifikat nicht vertrauenswürdig (`ca_cert_file` fehlt oder ohne `GLOBAL`) oder Hostname nicht im Zertifikat. |
| `gateway is not ready: not the leader` | Port-Forward auf einen bestimmten Pod statt auf `svc/quackmux`. |
| `quackmux: not permitted: …` | Share-Level, Profil, Subdomain oder Gruppe für den Benutzer nicht erlaubt. |
| `quackmux: could not provide an engine: engine limit reached …` | `limits.maxEngines`, `maxEnginesPerUser` oder `maxStartingEngines` erreicht; `GET /api/v1/engines` zeigt, wer sie belegt. |

Mit HA zeigt `kubectl logs deployment/quackmux` irgendeinen Pod. Den Leader zeigt:

```bash
kubectl -n quackmux logs -l app.kubernetes.io/component=gateway,quackmux.io/leader=true -f
```

Weitere Fälle: „Fehlersuche“ in `deploy/kubernetes/README.md`.

## Kustomize statt Helm

1. Das Repository auf dem Tag des Releases auschecken: `git checkout v$VERSION`.
2. Ein eigenes Overlay mit `resources: [<pfad>/deploy/kubernetes/overlays/ha]` anlegen. Darin:
   * `secretGenerator` mit `behavior: replace` für `session-key`, `admin-token` und `users.yaml`. In
     `base/secrets` stehen nur öffentliche Platzhalter. Anleitung: „Echte Secrets erzeugen“ in
     `deploy/kubernetes/README.md`.
   * Den auskommentierten Service `quackmux-external` aus `base/service.yaml` übernehmen, mit
     `quackmux.io/leader: "true"` im Selektor.
   * Den TLS-Patch des Deployments und `server.tls` in der Konfiguration, siehe „Von außen: L4-Load-Balancer“ in
     `deploy/kubernetes/README.md`.
3. `kubectl apply -k <overlay>`.

Kustomize legt den Namespace selbst an. Die Schritte 4, 5 und 9 bis 13 gelten genauso; den Admin-Token habt ihr
dann selbst erzeugt, und statt `helm upgrade` nehmt ihr `kubectl apply -k`.
