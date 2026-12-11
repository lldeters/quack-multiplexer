# quackmux auf Kubernetes

Kustomize-Manifeste für das quackmux-Gateway. Das Gateway startet die Engines (DuckDB 2.0 mit
`quack_serve`) selbst als Pods in seinem Namespace und räumt sie nach Timeouts wieder ab. Dieselben Objekte
installiert das Helm-Chart [deploy/helm/quackmux](../helm/quackmux/README.md) (mit `ha.enabled` die von
`overlays/ha`); was dort anders ist, steht in dessen README, alles andere gilt für beide.

```
deploy/kubernetes/
├── base/                 Gateway (1 Replika), RBAC, Service, NetworkPolicies
│   ├── config.yaml       Gateway-Konfiguration (wird zur ConfigMap quackmux-config)
│   └── secrets/          PLATZHALTER: Session-Key, Admin-Token, users.yaml
└── overlays/
    ├── ha/               2 Replikas mit Leader-Election, PodDisruptionBudget
    └── dev/              kind: ohne Authentifizierung, kleine Ressourcen
```

Alle Konfigurationsoptionen mit ihren Defaults stehen in
[examples/config.kubernetes.yaml](../../examples/config.kubernetes.yaml), Client-Beispiele in
[examples/client.sql](../../examples/client.sql).

## Voraussetzungen

* Kubernetes 1.30 oder neuer, `kubectl` 1.27 oder neuer (enthält Kustomize v5).
* Ein CNI, das NetworkPolicies durchsetzt (Calico, Cilium …). Sonst wirken die Policies nicht, und Pods im
  Cluster könnten Engines unter Umgehung des Gateways erreichen.
* Images:
  * Gateway `ghcr.io/lldeters/quackmux:0.3.0`. Der Entrypoint des Images muss das `quackmux`-Binary sein; das
    Deployment übergibt nur die Argumente `serve -config /etc/quackmux/config.yaml`.
  * Engine `ghcr.io/lldeters/duckdb-engine:2.0.0-0.3.0` (DuckDB 2.0.0; nach dem Bindestrich die quackmux-Version)
    aus [images/engine](../../images/engine), in `config.yaml` für alle Größen in `profileDefaults.image`
    eingetragen (`profiles.<name>.image` überschreibt es für eine Größe).
  * Beide Images veröffentlicht der Release-Workflow für amd64 und arm64 auf der GitHub Container Registry
    ([docs/releasing.md](../../docs/releasing.md)). Die Tags sind unveränderlich; ein neues Release ändert die
    Referenzen im Repository.
  * Eigene Registry: das Gateway-Image per `kustomize edit set image ghcr.io/lldeters/quackmux=registry.example.com/quackmux:1.2.3`
    (bzw. `images:` im Overlay), das Engine-Image in `config.yaml`. Private Registries brauchen
    `imagePullSecrets`: für das Gateway per Patch des Deployments, für Engines in `profileDefaults.imagePullSecrets`.

## Installation

1. Echte Secrets erzeugen (nächster Abschnitt). Die Dateien unter `base/secrets/` sind öffentlich bekannte
   Platzhalter. Solange Session-Key oder Admin-Token Platzhalter sind, startet das Gateway nicht (außer mit
   `auth.mode: none`, etwa im Overlay `dev`). Den Beispiel-Token der Platzhalter-`users.yaml` ignoriert es immer.
   Eine leere Tokendatei (etwa nach einem fehlgeschlagenen `quackmux token > …`) ist ebenfalls ein Startfehler.
2. Anwenden und warten:

   ```sh
   kubectl apply -k deploy/kubernetes/base        # bzw. Ihr eigenes Overlay
   kubectl -n quackmux rollout status deployment/quackmux
   kubectl -n quackmux get pods
   ```

Das Gateway meldet sich bereit (`1/1 READY`), sobald seine Engine-Registry synchronisiert ist. Engine-Pods
entstehen erst beim ersten `ATTACH`, etwa `quack-user-alice-x7k2p` oder `quack-connection-conn-x7k2p`. Ohne
Sessions beendet das Gateway sie nach `engine.idleTimeout` (USER/GROUP/SERVER 30 min, CONNECTION sofort).

| Objekt | Zweck |
|---|---|
| Namespace `quackmux` | Gateway und Engines. Pod Security `restricted` wird durchgesetzt. |
| ServiceAccount, Role, RoleBinding `quackmux-gateway` | Engine-Pods, ihre Token-Secrets und die Daten-Volumes persistenter Profile verwalten, Events schreiben, Lease (HA) |
| ConfigMap `quackmux-config-<hash>` | `config.yaml`, gemountet als `/etc/quackmux/config.yaml` |
| Secrets `quackmux-session-key-<hash>`, `quackmux-admin-token-<hash>`, `quackmux-users` | `/etc/quackmux/session/key`, `/etc/quackmux/admin/token`, `/etc/quackmux/users/users.yaml` |
| Deployment `quackmux` | Gateway, 1 Replika, Strategie `Recreate` |
| Service `quackmux` | ClusterIP: 9494 (Quack), 9495 (Admin-API, Probes, Metriken) |
| NetworkPolicies | Engines nur vom Gateway auf 9494; Gateway: 9494 von überall, 9495 nur aus dem Namespace |
| PersistentVolumeClaims `quackmux-data-…` | nur mit persistenten Profilen: Daten eines Engine-Schlüssels, angelegt vom Gateway. Sie überleben Engines und Gateway, nicht aber ihren Namespace: `kubectl delete -k` löscht den Namespace samt allen Daten ([Persistente Daten](#persistente-daten)) |

Warum `Recreate` und nur eine Replika? Ohne Leader-Election darf genau ein Gateway die Engines verwalten. Ein
Rollout ist daher eine kurze Unterbrechung: Das neue Gateway startet erst, wenn das alte geendet hat. Das alte
nimmt ab dem Herunterfahren nichts Neues mehr an, lässt laufende Requests bis zu `server.drainTimeout` (30 s)
auslaufen und endet dann ([Neustarts](#neustarts-und-verwaiste-verbindungen)). Jede Sekunde davon ist für alle
Clients Ausfall; neue Verbindungen scheitern bis zum Start des neuen Gateways mit „Could not connect to server“.
Die Sessions überleben das (versiegelte Connection-IDs, gemeinsamer Session-Key). Ohne Unterbrechung lässt sich
das Gateway nur mit Leader-Election ersetzen: Dort übergibt das alte Gateway an einen Nachfolger, bevor es aufhört
zu bedienen, leitet Requests bis dahin an ihn weiter und wickelt danach seine laufenden Requests ab; Clients
merken davon nur eine kurze Verzögerung ([Hochverfügbarkeit](#hochverfügbarkeit-overlaysha)). Für die Produktion
ist das der empfohlene Weg.

Ressourcen des Gateways: Requests 250m CPU / 512 MiB, Limits 2 CPU / 2 GiB, `GOMEMLIMIT=1800MiB`. Der größte
Verbraucher ist der Nachrichtenpuffer (`server.upstream.bufferBudgetBytes`, 1 GiB). Wer das Speicherlimit
senkt, senkt das Budget und `GOMEMLIMIT` mit (Beispiel: `overlays/dev`). Ein Benutzer belegt davon höchstens
`server.upstream.maxBufferedBytesPerUser` (Default ein Viertel des Budgets); seine weiteren Nachrichten streamt
das Gateway, statt sie zu puffern, damit ein einzelner Benutzer die anderen nicht vom Puffer verdrängt.

## Echte Secrets erzeugen

Die Werkzeuge stecken im Binary (`go build -o bin/quackmux ./cmd/quackmux`):

```sh
quackmux token                            # neues Token und sein sha256
# token:  …43 Zeichen…   -> bekommt der Benutzer
# sha256: …64 Hex…       -> kommt in users.yaml
quackmux hash-token < token.txt           # sha256 eines bestehenden Tokens; von stdin gelesen,
                                          # erscheint es weder in der Prozessliste noch in der Shell-History
```

Legen Sie ein eigenes Overlay außerhalb dieses Repositorys an und checken Sie echte Secrets nirgends ein
(oder erzeugen Sie die Dateien in der Pipeline aus einem Tresor):

```
meine-umgebung/
├── kustomization.yaml
└── secrets/
    ├── session-key
    ├── admin-token
    └── users.yaml
```

```sh
mkdir -p meine-umgebung/secrets
quackmux token | sed -n 's/^token: *//p' > meine-umgebung/secrets/session-key
quackmux token | sed -n 's/^token: *//p' > meine-umgebung/secrets/admin-token
```

PowerShell:

```powershell
(bin\quackmux.exe token | Select-String '^token:').Line.Split()[-1] | Out-File -Encoding ascii -NoNewline meine-umgebung\secrets\session-key
(bin\quackmux.exe token | Select-String '^token:').Line.Split()[-1] | Out-File -Encoding ascii -NoNewline meine-umgebung\secrets\admin-token
```

`meine-umgebung/secrets/users.yaml` (Format und Regeln: [examples/users.yaml](../../examples/users.yaml)):

```yaml
users:
  - name: alice
    groups: [analytics]            # die erste Gruppe ist der Default für share_level=group
    tokens:
      - sha256: "<sha256 aus quackmux token>"
        description: "Laptop"
        expires: "2027-06-30T00:00:00Z"   # optional
```

`meine-umgebung/kustomization.yaml`:

```yaml
apiVersion: kustomize.config.k8s.io/v1beta1
kind: Kustomization
resources:
  - ../quack-multiplexer/deploy/kubernetes/base     # oder .../overlays/ha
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
```

```sh
kubectl apply -k meine-umgebung
```

* **Session-Key:** mindestens 16 Bytes, besser 32 Zufallsbytes (`quackmux token` liefert 32). Alle Replikas
  brauchen denselben. Einfach ausgetauscht beendet ein neuer Key alle Sessions: Die Clients bekommen „Invalid
  connection id“ und müssen neu attachen. Ohne Unterbrechung geht es in drei Rollouts, siehe
  [Session-Key wechseln](#session-key-wechseln).
* **Admin-Token:** schützt `/api/v1/…`. Eine Änderung erzeugt einen neuen Secret-Namen und rollt das Gateway
  neu aus.
* **users.yaml:** Dieses Secret hat keinen Hash-Suffix. `kubectl apply` aktualisiert es an Ort und Stelle;
  Kubelet und Gateway (`auth.static.reloadInterval`) übernehmen die Änderung nach etwa einer Minute, ohne
  Neustart. Eine ungültige Datei wird abgelehnt und die bisherigen Benutzer bleiben aktiv; der Grund steht im
  Gateway-Log. Die Änderung gilt auch für offene Sessions: Wer entfernt oder gesperrt wird, ein entferntes oder
  abgelaufenes Token benutzt oder die Gruppe einer `GROUP`-Session verlässt, verliert seine Sessions, sobald das
  Gateway die Datei geladen hat, bei der nächsten Session-Prüfung (`session.checkInterval`, 5 s); eine laufende
  Query wird abgebrochen. Eine leere Liste (`users: []`)
  beendet alle Sessions. Wer einen Benutzer sicher aussperren will (etwa nach einem geleakten Token), setzt
  `disabled: true`: Das prüft das Gateway auch nach einem Neustart oder Failover, ein entferntes Token nicht. Mit
  `auth.mode: jwt` laufen offene Sessions dagegen weiter, mit `auth.jwt.closeSessionsAtExpiry: true` bis zum
  `exp` des Tokens.
* Leerzeichen und Zeilenumbrüche am Dateiende ignoriert das Gateway.
* Die Base lässt sich auch remote einbinden, z. B.
  `https://github.com/<org>/quack-multiplexer//deploy/kubernetes/base?ref=<tag>`.

### Session-Key wechseln

Das Gateway versiegelt jede Connection-ID mit dem Session-Key. Neben dem aktuellen Key nimmt es frühere Keys
an (`server.previousSessionKeyFiles`): IDs, die mit ihnen versiegelt sind, öffnet es weiter; neue IDs versiegelt es
nur mit dem aktuellen. So lässt sich der Key wechseln, ohne dass ein Client neu attachen muss. Das Secret wird
komplett nach `/etc/quackmux/session/` gemountet, ein zweiter Eintrag `previous` liegt also unter
`/etc/quackmux/session/previous`.

1. **Neuen Key verteilen.** Neuen Key erzeugen und zunächst nur als früheren Key eintragen; versiegelt wird noch
   mit dem alten. Rollout abwarten. Erst danach können alle Replikas IDs mit dem neuen Key öffnen, auch die, die
   während des nächsten Rollouts noch laufen.

   ```sh
   quackmux token | sed -n 's/^token: *//p' > meine-umgebung/secrets/session-key-neu
   ```

   ```yaml
   # kustomization.yaml
   secretGenerator:
     - name: quackmux-session-key
       behavior: replace
       files: [key=secrets/session-key, previous=secrets/session-key-neu]
   ```

   ```yaml
   # config.yaml (und overlays/ha/config.yaml)
   server:
     sessionKeyFile: /etc/quackmux/session/key
     previousSessionKeyFiles: [/etc/quackmux/session/previous]
   ```

2. **Tauschen.** `key=secrets/session-key-neu, previous=secrets/session-key`, die Konfiguration bleibt. Rollout
   abwarten. Neue Sessions bekommen IDs mit dem neuen Key, laufende behalten ihre alten.
3. **Alten Key entfernen,** sobald keine Session von vor Schritt 2 mehr offen ist: `previous` aus dem Secret und
   `previousSessionKeyFiles` aus der Konfiguration streichen. Welche Sessions noch laufen, zeigt
   `GET /api/v1/sessions` (Feld `createdAt`, siehe [Admin-API](#admin-api)). Sessions ohne Queries schließt das
   Gateway nach `session.idleTimeout` (6 h); aktive Sessions laufen ohne `session.maxLifetime` unbegrenzt. Wer
   nicht warten will, entfernt den Key trotzdem: Die übrigen Clients bekommen dann „Invalid connection id“ und
   attachen neu.

Mit `overlays/ha` leitet eine Replika Requests, die sie nicht selbst bedient, mit einem signierten Header an den
Leader weiter ([Hochverfügbarkeit](#hochverfügbarkeit-overlaysha)). Den Schlüssel dafür leitet sie aus dem
aktuellen Session-Key ab und prüft fremde Header auch mit den früheren Keys; die drei Schritte halten also auch das
Weiterleiten während jedes Rollouts intakt.

Mit Helm gilt dasselbe für ein eigenes Secret (`secrets.sessionKey.existingSecret`, siehe
[Helm-Chart](../helm/quackmux/README.md#secrets)). Der Secret-Name ändert sich dort nicht; nach jeder Änderung
`kubectl -n quackmux rollout restart deployment/quackmux`.

Ein geleakter Key gehört nicht in `previousSessionKeyFiles`, denn mit ihm versiegelte IDs nähme das Gateway
weiter an. Nach einem Leak den Key deshalb direkt austauschen, ohne früheren Key; die Clients attachen neu.

## Verbinden

### Port-Forward (zum Testen)

```sh
kubectl -n quackmux port-forward svc/quackmux 9494:9494 9495:9495
```

```sql
CREATE SECRET (TYPE quack, TOKEN 'change-me-example-token-0000', SCOPE 'quack:localhost:9494');
ATTACH 'quack:localhost:9494' AS lake;
FROM lake.query('SELECT 42');
DETACH lake;
```

`localhost` spricht der Client per HTTP an. Das Token ist das öffentliche Beispiel-Token aus
`base/secrets/users.yaml`; mit Ihrem eigenen Overlay gilt Ihr eigenes. Mit `server.tls` scheitert dieses `ATTACH`
mit `Bad Request`; dann pinnt der Client das Zertifikat, oder er verbindet sich mit `(DISABLE_SSL false)` und
`DNS:localhost` im Zertifikat ([docs/tls.md](../../docs/tls.md#was-sich-für-bestehende-clients-ändert)).

### Im Cluster

Andere Pods erreichen das Gateway unter `quackmux.quackmux.svc.cluster.local:9494`. Für jeden Host außer
`localhost` erwartet der DuckDB-Client HTTPS; ohne `server.tls` spricht das Gateway Plain HTTP, also:

```sql
CREATE SECRET (TYPE quack, TOKEN '…', SCOPE 'quack:quackmux.quackmux.svc.cluster.local:9494');
ATTACH 'quack:quackmux.quackmux.svc.cluster.local:9494' AS lake (DISABLE_SSL true);
```

Mit `server.tls` entfällt `DISABLE_SSL` (sonst `Bad Request`); dann muss der Name des Service im Zertifikat
stehen, oder die Clients pinnen es.

### Von außen: L4-Load-Balancer

`base/service.yaml` enthält auskommentiert den Service `quackmux-external` vom Typ `LoadBalancer` (nur Port
9494, `externalTrafficPolicy: Local`). Übernehmen Sie ihn in Ihr Overlay; mit `overlays/ha` gehört
`quackmux.io/leader: "true"` in seinen Selektor, sonst erreicht er auch den Follower (siehe „Hochverfügbarkeit“).
Mit Plain HTTP gehen die Tokens im Klartext über das Netz; außerhalb vertrauenswürdiger Netze gehört TLS davor:

* **TLS am Load Balancer:** Ein L4-Load-Balancer (TCP), der TLS terminiert und auf Port 9494 der Pods
  weiterleitet. Die Clients verbinden sich dann ohne `DISABLE_SSL`.
* **TLS im Gateway (`server.tls`):** Ein Zertifikat als Secret einbinden, z. B. von cert-manager
  (`tls.crt`, `tls.key`). Patch im eigenen Overlay:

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

  und in der Konfiguration:

  ```yaml
  server:
    tls:
      certFile: /etc/quackmux/tls/tls.crt
      keyFile: /etc/quackmux/tls/tls.key
  ```

  Das Zertifikat muss zum Hostnamen passen und für den Client vertrauenswürdig sein, oder die Clients pinnen es
  ([Selbstsigniertes Zertifikat und `ssl_fingerprint`](#selbstsigniertes-zertifikat-und-ssl_fingerprint)). Das
  Gateway lädt es beim Start; nach einer Erneuerung `kubectl -n quackmux rollout restart deployment/quackmux` (im
  HA-Modus übergibt der Rollout selbst an einen neuen Pod, siehe unten). Dabei leitet der alte Leader an Pods
  weiter, die schon das neue Zertifikat ausliefern; er nimmt es an, sobald es in seiner eigenen Zertifikatsdatei
  steht (das Kubelet aktualisiert ein gemountetes Secret innerhalb von etwa einer Minute, mit `subPath` nie). Den
  Neustart also nach der Erneuerung des Secrets auslösen, nicht im selben Moment.
* **Idle-Timeout des Load Balancers:** Während die Engine rechnet, fließen in einem FETCH-Request keine Bytes.
  Das Idle-Timeout muss deutlich über der längsten erwarteten Rechenzeit liegen (anbieterspezifische
  Annotation, Beispiel in `service.yaml`).

> **Kein L7-Ingress vor das Gateway.** HTTP-Ingress-Controller und L7-Load-Balancer haben typischerweise
> Request-Timeouts von 30–60 s und Body-Limits um 1 MiB (ingress-nginx: `proxy-read-timeout` 60 s,
> `proxy-body-size` 1m). Ein FETCH blockiert aber, bis die Engine den nächsten Batch fertig hat (bei langen
> Queries minutenlang), und `SEND_DATA`-Requests (Daten vom Client, z. B. Inserts) sind bis zu 100 MiB groß.
> Der Client meldet dann nur „Failed to send message“. Wenn es nicht anders geht: Timeouts auf Stunden,
> Body-Limit auf mindestens 100 MiB, Request-Buffering aus (ingress-nginx:
> `nginx.ingress.kubernetes.io/proxy-read-timeout`, `…/proxy-send-timeout`, `…/proxy-body-size`,
> `…/proxy-request-buffering: "off"`).

### Selbstsigniertes Zertifikat und `ssl_fingerprint`

Ohne CA genügt ein selbstsigniertes Zertifikat, wenn die Clients seinen SHA-256-Fingerprint pinnen. Zertifikat,
Secret (für den Patch oben) und Fingerprint (die Namen im `subjectAltName` brauchen nur Clients, die das Zertifikat
statt eines Pins als CA hinterlegen):

```sh
openssl req -x509 -newkey ec -pkeyopt ec_paramgen_curve:prime256v1 -nodes -days 730 \
  -subj '/CN=quackmux.example.com' \
  -addext 'subjectAltName=DNS:quackmux.example.com,DNS:quackmux.quackmux.svc.cluster.local,DNS:localhost' \
  -keyout tls.key -out tls.crt
kubectl -n quackmux create secret tls quackmux-tls --cert=tls.crt --key=tls.key
kubectl -n quackmux get secret quackmux-tls -o jsonpath='{.data.tls\.crt}' | base64 -d |
  openssl x509 -noout -fingerprint -sha256 | cut -d= -f2
```

```sql
SET GLOBAL http_timeout = 86400;
CREATE SECRET (TYPE quack, TOKEN 'mein-token?subdomain=bi', SSL_FINGERPRINT 'F8:C0:31:…:BB:7D',
               SCOPE 'quack:quackmux.example.com:9494');
ATTACH 'quack:quackmux.example.com:9494' AS lake;
```

Ein gepinnter Client prüft nur den Fingerprint, nicht Hostname oder Ablaufdatum. Er sendet keine
`EXTRA_HTTP_HEADERS` (Optionen gehören in den Token) und bricht ohne das `SET GLOBAL http_timeout` jeden Request
nach 30 s ab, ohne geladenes httpfs nach 300 s: auch ein `ATTACH`, das auf den Start einer Engine wartet, und ein
FETCH, der auf die Zeilen einer langen Query wartet. Ein neues Zertifikat ändert den Fingerprint; das Gateway
liefert es mit dem nächsten Neustart aus, die Clients brauchen dann den neuen Pin. Details und Fehlermeldungen:
[docs/tls.md](../../docs/tls.md).

## Share-Levels und Optionen

| Share-Level | Engine | Hinweis |
|---|---|---|
| `connection` | eigener Pod pro `ATTACH`, endet mit dem `DETACH` | stärkste Isolation; ein Pod-Start pro Verbindung (vorgestartet: `profiles.<name>.warmPool.size`) |
| `user` (Default) | ein Pod pro Benutzer (je Subdomain und Profil) | |
| `group` | ein Pod pro Gruppe | Option `group`, sonst die erste Gruppe des Benutzers |
| `server` | ein Pod für alle (je Subdomain und Profil) | |

Optionen im Token funktionieren mit jedem Client-Transport:

```sql
CREATE SECRET (TYPE quack, TOKEN 'mein-token?share_level=connection&profile=l',
               SCOPE 'quack:quackmux.example.com:9494');
```

Alternativ als HTTP-Header über `EXTRA_HTTP_HEADERS` (nicht zusammen mit `ssl_fingerprint`-Pinning; dieser
Client-Pfad sendet keine Zusatz-Header):

```sql
CREATE SECRET (TYPE quack, TOKEN 'mein-token', SCOPE 'quack:quackmux.example.com:9494',
               EXTRA_HTTP_HEADERS MAP {'X-Quackmux-Share-Level': 'server', 'X-Quackmux-Subdomain': 'bi'});
```

| Option | Header | Werte |
|---|---|---|
| `share_level` | `X-Quackmux-Share-Level` | `connection`, `user`, `group`, `server` |
| `subdomain` | `X-Quackmux-Subdomain` | `[a-z0-9-]`, max. 32 Zeichen (Default `default`) |
| `profile` | `X-Quackmux-Profile` | ein Profil aus `config.yaml` (Base: `xs`, `s`, `m`, `l`, `xl`, siehe [Engine-Größen](#engine-größen); Default `s`) |
| `group` | `X-Quackmux-Group` | eine Gruppe des Benutzers |
| `memory` | `X-Quackmux-Memory` | Speicher der Engine, z. B. `12Gi`; nur bei Profilen mit `sizing` ([Größe frei wählen](#größe-frei-wählen-sizing)) |
| `cpu` | `X-Quackmux-Cpu` | CPU der Engine, z. B. `3` oder `1500m`; nur bei Profilen mit `sizing` |

Priorität: Token-Optionen vor Headern, Header vor `overrides[].defaults`, diese vor `defaults`. Was ein
Benutzer wählen darf, regeln `profiles.<name>.allowedShareLevels`, `allowedUsers`, `allowedGroups`,
`allowedSubdomains` und `overrides` (in der Base: `l` und `xl` nur mit `user` oder `connection`). Verstöße meldet der
Client als `quackmux: not permitted: …`.

## Engine-Größen

Die Konfiguration von `base` und `overlays/ha` (und damit das Helm-Chart) bringt fünf Größen mit. Ein Client wählt
eine mit der Option `profile`, z. B. `TOKEN 'mein-token?profile=m'`. Ohne die Option bekommt er `s`
(`defaults.profile`).

| Größe | CPU (Request) | `threads` | Speicher (Request = Limit) | `memory_limit` | Auslagerung | ephemeral-storage Request / Limit | Share-Levels | Ende ohne Sessions | Grenzen |
|---|---|---|---|---|---|---|---|---|---|
| `xs` | 0,5 | 1 | 2 Gi | 1.5GB | 4 GiB | 1 Gi / 6 Gi | alle | nach 30 min | – |
| `s` (Default) | 1 | 2 | 4 Gi | 3GB | 8 GiB | 1 Gi / 10 Gi | alle | nach 30 min | – |
| `m` | 2 | 4 | 8 Gi | 6GB | 16 GiB | 1 Gi / 18 Gi | alle | nach 30 min | – |
| `l` | 4 | 4 | 16 Gi | 12GB | 32 GiB | 1 Gi / 34 Gi | `user`, `connection` | nach 15 min | 8 insgesamt, 2 pro Benutzer |
| `xl` | 8 | 8 | 32 Gi | 24GB | 64 GiB | 1 Gi / 66 Gi | `user`, `connection` | nach 10 min | 4 insgesamt, 1 pro Benutzer |

Ein CPU-Limit gibt es nicht. „Auslagerung“ ist `settings.max_temp_directory_size`, „Ende ohne Sessions“ die
Leerlaufzeit von `user`-, `group`- und `server`-Engines (`engine.idleTimeout`, bei `l` und `xl` das kürzere
`idleTimeout` des Profils); `connection`-Engines enden mit ihrer Session. Dazu kommen die Grenzen für alle Größen
zusammen: höchstens 40 Engines (`limits.maxEngines`), höchstens 4 pro Benutzer (`limits.maxEnginesPerUser`).
Die Profile `default` und `large` gibt es noch eine Weile als Kopien von `s` und `l`
([Übergang](#übergang-von-default-und-large)).

### Welche Größe?

* **`s`** ist der Default und reicht für die meisten interaktiven Abfragen, Dashboards und Dateien bis zu einigen
  GiB. Mit `s` anfangen und erst wechseln, wenn es nicht reicht.
* **`xs`** für viele kleine, leichte Sessions: Lookups, kleine CSV- oder Parquet-Dateien, Tests. Ein Thread, halbe
  CPU; der Cluster bringt doppelt so viele davon unter wie von `s`.
* **`m`**, wenn Queries auf `s` regelmäßig auslagern oder lange brauchen: Joins, Aggregationen und Sortierungen
  über mehrere GiB.
* **`l` und `xl`** für einzelne schwere Jobs (große Joins, Fensterfunktionen, Exporte über Dutzende GiB). Sie
  reservieren viel vom Cluster, auch während sie auf die nächste Query warten. Deshalb gibt es sie nur als eigene
  Engine (`user` oder `connection`), in begrenzter Zahl und mit kürzerer Leerlaufzeit. `group` und `server` lehnt
  das Gateway mit `quackmux: not permitted: profile "xl" does not allow share level GROUP` ab: Eine geteilte große
  Engine bliebe für alle reserviert, solange irgendwer eine Session darauf hat.
* **Anzeichen für die nächste Größe:** Eine Query scheitert mit `Out of Memory Error: failed to offload data block
  … This limit was set by the 'max_temp_directory_size' setting.` (die Auslagerung ist voll), oder sie lagert viel
  aus und wird dadurch langsam. Mehr `threads` helfen nur, solange der Speicher reicht.
* **Eine andere Größe ist eine andere Engine.** Das Profil gehört zum Engine-Schlüssel: Tabellen, die eine
  Session auf ihrer `user`-Engine der Größe `s` angelegt hat, gibt es auf der Engine der Größe `m` nicht.
  Größe wechseln heißt: mit der anderen Option neu attachen.

### Die Regeln hinter den Werten

Wer eigene Größen anlegt oder die Werte an seine Nodes anpasst, hält sich am besten an dieselben Regeln:

* **Speicher-Request gleich Limit.** Der Scheduler reserviert den ganzen Speicher der Engine; ein Node nimmt nur so
  viele Engines auf, wie Speicher da ist. Bei Speicherdruck auf dem Node räumt das Kubelet zuerst Pods, die mehr
  belegen als angefordert; eine Engine gehört nie dazu.
* **CPU nur als Request, kein Limit.** Der Request sichert der Engine ihren Anteil, freie CPU des Nodes darf sie
  mitnutzen, und es gibt keine Drosselung durch ein CPU-Limit. `threads` ist bei `xs`, `s` und `m` das Doppelte des
  Requests, bei `l` und `xl` gleich dem Request. Wer eine harte Grenze braucht (z. B. wegen einer ResourceQuota
  auf `limits.cpu`), setzt `resources.limits.cpu` im Profil oder in `profileDefaults`; `validate` warnt, wenn
  `threads` darüber liegt.
* **`memory_limit` etwa 75 % von `limits.memory`.** Daran hält sich DuckDB mit seinem Puffer, braucht darüber
  hinaus aber Speicher für Verbindungen, Extensions wie httpfs, Abfragepläne und den Allokator. Erreicht der
  Container sein Limit, beendet ihn der Kernel (`OOMKilled`), mit allen Sessions darauf. `quackmux validate` und
  der Start des Gateways warnen ab 90 %. Achtung bei den Einheiten: `GB` ist bei DuckDB 1000³ Byte, `GiB` und `Gi`
  bei Kubernetes 1024³; `3GB` sind also 70 % von `4Gi`.
* **Auslagerung das Doppelte von `limits.memory`**, `ephemeral-storage` mit 1 Gi angefordert und mit der
  Auslagerung plus 2 Gi begrenzt ([Plattenplatz für Auslagerungen](#plattenplatz-für-auslagerungen)). `validate`
  warnt, wenn `max_temp_directory_size` nicht unter `limits.ephemeral-storage` liegt.

### Grenzen pro Größe

Zwei Felder je Profil begrenzen die Engines einer Größe, zusätzlich zu `limits.maxEngines` und
`limits.maxEnginesPerUser` (0 oder weggelassen: keine eigene Grenze):

* **`profiles.<name>.maxEngines`** zählt alle Engines des Profils, die starten, laufen oder auslaufen, vorgestartete
  aus dem Warm-Pool eingeschlossen. Darüber scheitert der Start mit
  `quackmux: could not provide an engine: engine limit reached for profile xl: 4 engines running
  (profiles.xl.maxEngines)`. Den Warm-Pool füllt das Gateway nur bis unter die Grenze auf; `validate` warnt, wenn
  `warmPool.size` nicht darunter liegt.
* **`profiles.<name>.maxEnginesPerUser`** zählt die Engines des Profils, die Sessions eines Benutzers gestartet
  oder aus dem Warm-Pool übernommen haben, jedes Share-Levels: Auch eine `server`-Engine für eine neue Subdomain
  zählt für den, dessen Session sie gestartet hat. Sessions auf einer Engine, die schon läuft, zählen nicht,
  ebenso wenig auslaufende Engines (sie enden mit ihrer letzten Session, für `maxEngines` zählen sie weiter).
  Meldung: `engine limit reached for profile xl: user "alice" already has 1 engines of this profile
  (profiles.xl.maxEnginesPerUser)`.

**Geerbte Grenzen teilen sich das Budget.** Erbt ein Profil eine Grenze über `extends`, zählen seine Engines mit
denen des Profils, das sie setzt: `large` (`extends: l`) und `l` haben zusammen höchstens 8 Engines und 2 pro
Benutzer, und die Meldung nennt `profiles.l.maxEngines`. Ein eigenes Budget bekommt ein Profil, das die Grenze
selbst setzt (z. B. `l-dediziert` mit `maxEngines: 4`) oder mit `null` aufhebt. In `profileDefaults` sind die
beiden Felder nicht erlaubt; für alle Größen zusammen gelten `limits.maxEngines` und `limits.maxEnginesPerUser`.

Abgelehnte Starts zählt `quackmux_connect_failures_total{reason="limit"}`. Welche Engines welcher Größe laufen,
zeigt `GET /api/v1/engines` (Feld `profile`) oder `kubectl -n quackmux get pods -L quackmux.io/profile`. Die
Grenzen in `base` sind Startwerte: an die Zahl und Größe der Nodes anpassen.

### Größe frei wählen (`sizing`)

Statt nur zwischen den festen Größen zu wählen, kann ein Client Speicher und CPU auch selbst angeben, wenn das Profil
es erlaubt. Das Profil bleibt die Vorlage; der Betreiber gibt nur die Grenzen vor. In `base` ist das aus (ein
auskommentiertes Beispiel steht bei `s` in `config.yaml`). Einschalten pro Profil:

```yaml
profiles:
  s:
    # ... wie bisher ...
    sizing:
      shareLevels: [CONNECTION, USER]   # Default; GROUP und SERVER behalten die Größe des Profils
      memory: {min: 1Gi, max: 32Gi, step: 1Gi}
      cpu: {min: 500m, max: "8", step: 500m}
```

Der Client gibt die Größe als Option an, im Token oder als Header (`X-Quackmux-Memory`, `X-Quackmux-Cpu`):

```sql
CREATE SECRET (TYPE quack, TOKEN 'mein-token?memory=12Gi&cpu=3', SCOPE 'quack:quackmux.example.com:9494');
ATTACH 'quack:quackmux.example.com:9494' AS lake;
```

Ohne `memory` und `cpu` gilt das Profil wie konfiguriert. Gibt der Client nur eins von beiden an, behält das andere
den Wert des Profils.

**Was skaliert wird.** `memory` ersetzt das Speicher-Limit des Engine-Containers (ohne Limit den Request).
Ein Request unter dem Limit behält sein Verhältnis zum Limit. Mit demselben Faktor skalieren `memory_limit`,
`max_temp_directory_size` und, bei Auslagerung auf die Platte des Nodes, das `ephemeral-storage`-Limit: die neue
Auslagerung plus der bisherige Abstand zwischen Auslagerung und Limit. Bei `s` mit `memory=12Gi` sind das 12 Gi
Request und Limit, `memory_limit` 8584MiB (wie `3GB` von 4 Gi etwa 70 %), 24 GiB Auslagerung und 26 Gi
`ephemeral-storage`. `cpu` ersetzt den CPU-Request (ohne Request das Limit); ein CPU-Limit und `threads` skalieren
mit (`s` mit `cpu=3`: 3 CPUs Request, 6 Threads). Werte, die das Profil nicht setzt, bleiben ungesetzt. Liegen die
Ressourcen im `podTemplate`, skaliert das Gateway diese, wie sie auch im Pod gelten.

**Einheiten.** Speicher mit `Ki`, `Mi`, `Gi`, `Ti` (1024er) oder `k`, `M`, `G`, `T` (1000er), auch in der
Schreibweise von DuckDB (`GiB`, `GB`) und in beliebiger Groß- und Kleinschreibung; `m` heißt hier Mega, nicht
Milli. Ohne Einheit sind es Bytes. CPU in Kernen mit bis zu drei Nachkommastellen (`2`, `1.5`) oder in Millikernen
(`1500m`).

**Rundung und Grenzen.** Das Gateway rundet auf ein Vielfaches von `step` auf (Default 256Mi bzw. 250m) und prüft
dann `min` (Default `step`) und `max` (Pflicht). `memory=8GB` wird bei `step: 1Gi` zu 8 Gi. Über `max` meldet
der Client `quackmux: not permitted: memory 64Gi is above the maximum 32Gi of profile "s"`, bei einem Profil ohne
`sizing` `profile "m" does not allow choosing the engine size (profiles.m.sizing is not set)`, bei `group`
oder `server` `profile "s" allows choosing the engine size only with share level CONNECTION or USER`. Eine
unlesbare Angabe ist `invalid option memory "8 Gi": use a size such as 8Gi, 8GiB, 1536Mi or 8G`. Wer genau die
Größe des Profils angibt, landet auf dessen normaler Engine, auch wenn sie nicht auf dem Raster von `step` oder
außerhalb von `min` und `max` liegt; ebenso eine Angabe, die auf sie aufgerundet wird.

**Jede Größe ist eine eigene Engine.** Die Größe gehört zum Engine-Schlüssel: `alice` mit `memory=12Gi` und
`alice` ohne Option haben zwei Engines, mit getrennten Tabellen. Ein grober `step` hält die Zahl der Varianten
klein. Für Engines eigener Größe gibt es keinen Warm-Pool: Eine `connection`-Session mit eigener Größe wartet auf
den Start ihres Pods, und auf einem vollen Cluster auch auf einen neuen Node.

**Grenzen.** `maxEngines` und `maxEnginesPerUser` des Profils zählen seine Engines aller Größen zusammen,
`limits.maxEngines` und `limits.maxEnginesPerUser` wie immer alle. `max` ist das, was ein einzelner Benutzer
anfordern kann, ohne den Betreiber zu fragen: Jeder darf `maxEnginesPerUser` Engines dieser Größe starten. Eine
ResourceQuota im Namespace begrenzt die Summe; Pods, die keinen Platz finden, bleiben `Pending`, bis
`startupTimeout` abläuft.

**Defaults.** `defaults` und `overrides[].defaults` nehmen `memory` und `cpu` wie die anderen Optionen. Sie
gelten nur, wo das Profil die Größe für das Share-Level erlaubt und der Wert in seine Grenzen passt; sonst greift
der nächste Default (erst der des Overrides, dann der globale), und ohne passenden bekommt die Session die Größe
des Profils, ohne Fehler. `quackmux validate` warnt vor Defaults, die in kein Profil passen.

```yaml
overrides:
  - groups: [data-science]
    defaults: {memory: 16Gi}
```

**Nicht möglich** mit `persistence` (jede Größe bekäme ein eigenes Volume) und mit dem Provider `static`.
`quackmux validate` prüft die Grenzen und warnt, wenn die kleinste oder größte Größe gegen die Regeln oben verstößt
(z. B. `memory_limit` über 90 % des Limits) oder `memory_limit` keine Byte-Angabe ist (`75%` skaliert nicht).
Mit Helm entfernt `config.profiles.s.sizing: null` nur den Schlüssel aus den Werten; ein von `profileDefaults`
geerbtes `sizing` schaltet erst `sizing: null` in der Datei ab ([`null` in Helm-Werten](#werte-erben-profiledefaults-und-extends)).

**Sichtbar** im Feld `size` von `GET /api/v1/engines` und in der Annotation `quackmux.io/key` des Pods
(`USER/alice/default/s;cpu=3,memory=12Gi#0`); das Label `quackmux.io/profile` bleibt `s`. Wird `max` gesenkt
oder `sizing` entfernt, gelten laufende Engines einer nicht mehr erlaubten Größe als veraltet und laufen aus wie
nach einer Profiländerung. **Zurück auf 0.2:** Ein Gateway 0.2 findet Engines eigener Größe, hält sie für veraltet
und lässt sie auslaufen; neue Sessions mit `memory` oder `cpu` im Token lehnt es als unbekannte Option ab,
die Header `X-Quackmux-Memory` und `X-Quackmux-Cpu` ignoriert es (die Session bekommt die Größe des Profils).

### Werte erben: `profileDefaults` und `extends`

Damit gemeinsame Werte nicht in jeder Größe stehen müssen, erbt jedes Profil von `profileDefaults` und optional von
einem anderen Profil (`extends`). Ein Profil ist `profileDefaults`, darüber die Profile seiner `extends`-Kette von
der Wurzel her, darüber seine eigenen Felder. Zusammengeführt wird wie bei den `config`-Werten des Helm-Charts:

* Maps (`settings`, `labels`, `annotations`, `nodeSelector`, `resources`, `resources.limits` …) werden Schlüssel
  für Schlüssel zusammengeführt.
* Jeder andere Wert ersetzt den geerbten, auch Listen (`env`, `tolerations`, `imagePullSecrets`,
  `allowedShareLevels` …) und leere Werte (`""`, `[]`). Wer erben will, lässt das Feld weg.
* `null` entfernt den geerbten Wert, z. B. `resources: {limits: {cpu: null}}`.

```yaml
profileDefaults:
  image: registry.example.com/duckdb-engine:2.0.0-0.2.0
  serviceAccountName: duckdb-engine
profiles:
  l-dediziert:                # wie l, aber auf eigenen Nodes
    extends: l
    nodeSelector: {node-pool: duckdb}
    tolerations:
      - {key: dedicated, operator: Equal, value: duckdb, effect: NoSchedule}
```

`extends` darf auf ein Profil zeigen, das selbst erbt; Zyklen und unbekannte Profile lehnt `validate` ab, ebenso
`extends` in `profileDefaults` und unbekannte Felder an jeder Stelle. `extends` und `description` ändern die Pods
nicht: Wer gleiche Werte nur in `profileDefaults` oder ein Elternprofil verschiebt, ersetzt keine laufende Engine.

**Clusterspezifische Werte gehören nicht in die Kopie aus diesem Repository**, sondern in eine eigene Datei im
eigenen Git: mit Helm eine Werte-Datei mit `config.profileDefaults` (Registry, Pull-Secrets, Service-Account,
Labels und Annotationen, Node-Auswahl), mit Kustomize die eigene `config.yaml` im eigenen Overlay. Die Größen
selbst bleiben dann die aus dem Repository und kommen mit jedem Update mit.

```yaml
# meine-werte.yaml (Helm)
config:
  profileDefaults:
    image: registry.example.com/duckdb-engine:2.0.0-0.2.0
    imagePullSecrets: [{name: registry}]
    serviceAccountName: duckdb-engine
    labels: {team: analytics}
```

**`null` in Helm-Werten:** Das Chart führt `config` mit seiner Datei zusammen, bevor das Gateway sie liest, und
entfernt dabei jeden Schlüssel mit `null`. Ein `null` in den Werten löscht also den Schlüssel aus der Datei; ein
geerbter Wert gilt dann wieder. Einen geerbten Wert entfernt nur ein `null` in der Datei selbst (`configYaml`)
oder ein eigener Wert in den Helm-Werten. Ganze Profile entfernt `config.profiles.<name>: null` wie bisher.

### Übergang von `default` und `large`

Bis Version 0.1.1 hießen die Größen `default` (heute `s`) und `large` (heute `l`). Beide Namen bleiben vorerst
als Profile mit `extends: s` bzw. `extends: l`; `?profile=large` funktioniert also weiter. Beim Update:

* **Mehr reservierter Speicher.** `default` fordert jetzt 4 Gi Speicher an (bisher 2 Gi bei 4 Gi Limit), `large`
  hat kein CPU-Limit mehr. Ein Node nimmt also weniger Engines auf; vorher prüfen, ob Nodes und ResourceQuota
  reichen ([Voraussetzungen](../../docs/deployment.md#1-voraussetzungen-prüfen)).
* **Neue Engines.** Sessions ohne Option bekommen jetzt Engines der Größe `s`. Laufende Engines von `default` und
  `large` haben eine geänderte Spec und laufen aus (`engine.replaceOnSpecChange`): Ihre Sessions bleiben bis
  `engine.drainTimeout`, neue Sessions mit `profile=default` oder `profile=large` bekommen neue Engines. Daten in
  `:memory:`-Engines gehen dabei wie bei jedem Engine-Wechsel verloren.
* **Eigene Anpassungen an `default` oder `large`** (z. B. `config.profiles.default.image` oder `persistence` in
  den Helm-Werten) gelten nur noch für diese beiden Profile, nicht für `s` und `l` und nicht für Sessions ohne
  Option. Image und andere gemeinsame Werte nach `config.profileDefaults` verschieben, den Rest nach `s` bzw. `l`;
  wer bei `default` bleiben will, setzt `config.defaults.profile: default`.

Später entfernt: Sobald kein Client mehr `default` oder `large` wählt
(`quackmux_sessions_opened_total{profile=~"default|large"}` steigt nicht mehr), `config.profiles.default: null` und
`config.profiles.large: null` setzen bzw. die beiden Profile aus der eigenen Datei löschen. Ein Client mit
`?profile=large` bekommt dann `quackmux: not permitted: unknown profile "large"`. In einer späteren Version fallen
sie auch aus der mitgelieferten Konfiguration.

Wer eine Größe entfernt, entfernt auch die Profile, die von ihr erben: `config.profiles.l: null` allein lehnt das
Chart beim Rendern ab (`profiles.large extends l, which the configuration does not define`), mit
`config.profiles.large: null` dazu geht es. Ebenso `s` nur zusammen mit `default`; `defaults.profile` muss dann
auf eine verbliebene Größe zeigen. Mit Kustomize lehnt `quackmux validate` die Datei ab.

## Eigene Profile mit Setup-SQL

Ein Profil ist die Vorlage für Engines: Größe, Image, Rechte und das SQL, das jede neue Engine ausführt, bevor sich
der erste Client verbindet. Clients wählen es mit `profile=<name>` im Token
([Optionen](#share-levels-und-optionen)). Was das SQL anlegt, sehen alle Sessions der Engine: Secrets,
angehängte Datenbanken und Kataloge, Makros, Views und globale Einstellungen (`SET GLOBAL`). Eigene Profile stehen
neben den Größen in `config.yaml` oder in den Helm-Werten; das Repository liefert keine, weil sie von Ihren
Datenquellen und Rechten abhängen.

Vorlage (alle Werte in spitzen Klammern sind Platzhalter):

```yaml
profiles:
  <name>:
    extends: m                          # Größe, Ressourcen und Settings von m erben (Engine-Größen)
    description: "<wofür das Profil da ist>"
    image: <registry>/duckdb-engine:<duckdb>-<variante>   # nur, wenn das SQL Extensions außer quack/httpfs braucht
    serviceAccountName: <service-account>                  # Cloud-Rechte der Engine (IRSA, Workload Identity …)
    env:
      - {name: <VARIABLE>, value: "<wert>"}
      - name: <GEHEIMNIS>
        valueFrom:
          secretKeyRef: {name: <kubernetes-secret>, key: <schlüssel>}
    allowedGroups: [<gruppe>]           # wer das Profil wählen darf (oder allowedUsers)
    allowedShareLevels: [USER, CONNECTION]
    settings:
      <duckdb_setting>: "<wert>"        # wird zu SET <duckdb_setting> = '<wert>';
    initSQL: |
      -- läuft vor quack_serve; der erste Fehler bricht den Start ab
      CREATE OR REPLACE SECRET <secret> (TYPE <typ>, <optionen>);
      ATTACH IF NOT EXISTS '<ziel>' AS <alias> (TYPE <typ>, <optionen>);
    postStartSQL: |
      -- optional, läuft nach quack_serve, z. B. die Härtung geteilter Engines
```

Mit Helm dasselbe unter `config.profiles.<name>` in der eigenen Werte-Datei. Zugangsdaten gehören nicht als Klartext
ins SQL: Besser ist eine Cloud-Identität über den ServiceAccount (`PROVIDER credential_chain`), sonst ein
Kubernetes-Secret als Umgebungsvariable, die das `initSQL` mit `getenv('<GEHEIMNIS>')` liest. Ungehärtet kann
jede Session dieselben Variablen lesen; wie man das verhindert, steht unter
[Härtung geteilter Engines](#härtung-geteilter-engines).

Ablauf:

1. **Image:** Das Default-Image enthält nur `quack` und `httpfs` (dazu, was DuckDB fest eingebaut hat: `parquet`,
   `json`, `icu`), und Engines installieren zur Laufzeit nichts. Braucht das SQL mehr (`iceberg` und `avro`, `aws`
   für `credential_chain`, `ducklake`, `postgres_scanner` …), ein eigenes Image bauen
   ([Weitere Extensions](../../images/engine/README.md#weitere-extensions)) und unter `image` eintragen.
2. **Prüfen:** `quackmux validate -config <datei>` lehnt unbekannte Felder ab, rendert jedes Profil als Pod und
   warnt unter anderem, wenn das SQL Extensions braucht, die das Default-Image nicht hat, bei Iceberg-Katalogen ohne
   `TABLE_RESOLUTION 'eager'` und bei `credential_chain` zusammen mit der Härtung. Das SQL selbst führt `validate`
   nicht aus; das geschieht erst beim Start einer Engine.
3. **Ausrollen** wie jede Konfigurationsänderung ([Konfiguration ändern](#konfiguration-ändern)). Ändert sich ein
   bestehendes Profil, laufen dessen Engines aus; neue Sessions bekommen Engines mit dem neuen SQL.
4. **Verbinden:**

   ```sql
   CREATE SECRET (TYPE quack, TOKEN '<token>?profile=<name>', SCOPE 'quack:<host>:<port>');
   ATTACH 'quack:<host>:<port>' AS <name>;
   SELECT * FROM <name>.<alias>.<schema>.<tabelle> LIMIT 10;
   ```

   Hat das Profil [`sizing`](#größe-frei-wählen-sizing), wählt der Client die Größe dazu, z. B.
   `?profile=<name>&memory=24Gi`.
5. **Wenn die Engine nicht startet,** meldet der Client
   `could not provide an engine: engine failed: engine <pod>: … the init SQL failed …`. Die Meldung nennt den
   gescheiterten Schritt, DuckDBs Fehler steht im Log des Pods (`kubectl -n quackmux logs <pod>`), der
   `engine.failedRetention` lang (Standard 10 Minuten) stehen bleibt ([Fehlersuche](#fehlersuche)).

Ein ausführliches Beispiel mit AWS Glue, IRSA und Iceberg steht unter
[Kataloge pro Profil einschränken](#kataloge-pro-profil-einschränken), eines für einen anderen REST-Katalog mit
Client-Secret unter [Beispiel: anderer REST-Katalog](#beispiel-anderer-rest-katalog).

## Admin-API

Port 9495, Bearer-Token aus dem Secret `quackmux-admin-token`; `/healthz`, `/readyz` und `/metrics` brauchen
keins. Die NetworkPolicy lässt Port 9495 nur aus dem Namespace zu, von außen also per Port-Forward:

```sh
kubectl -n quackmux port-forward svc/quackmux 9495:9495
TOKEN=$(cat meine-umgebung/secrets/admin-token)
# oder aus dem Secret, das das Deployment gerade verwendet:
# SECRET=$(kubectl -n quackmux get deployment quackmux \
#            -o jsonpath='{.spec.template.spec.volumes[?(@.name=="admin-token")].secret.secretName}')
# TOKEN=$(kubectl -n quackmux get secret "$SECRET" -o jsonpath='{.data.token}' | base64 -d)

curl -s -H "Authorization: Bearer $TOKEN" http://localhost:9495/api/v1/info
curl -s -H "Authorization: Bearer $TOKEN" "http://localhost:9495/api/v1/sessions?user=alice"
curl -s -H "Authorization: Bearer $TOKEN" http://localhost:9495/api/v1/engines
curl -s -X POST   -H "Authorization: Bearer $TOKEN" http://localhost:9495/api/v1/sessions/<session-id>/cancel
curl -s -X DELETE -H "Authorization: Bearer $TOKEN" "http://localhost:9495/api/v1/sessions/<session-id>?force=true"
curl -s -X POST   -H "Authorization: Bearer $TOKEN" http://localhost:9495/api/v1/engines/quack-user-alice-x7k2p/drain
curl -s -H "Authorization: Bearer $TOKEN" "http://localhost:9495/api/v1/volumes?owner=alice"
```

PowerShell:

```powershell
$token = (Get-Content -Raw meine-umgebung\secrets\admin-token).Trim()
curl.exe -s -H "Authorization: Bearer $token" http://localhost:9495/api/v1/engines
```

| Methode und Pfad | Wirkung |
|---|---|
| `GET /api/v1/info` | Version, Anzahl der Sessions und Engines nach Zustand |
| `GET /api/v1/sessions[?user=…][&engine=…]` | offene Sessions |
| `GET /api/v1/sessions/{id}` | eine Session samt Engine |
| `DELETE /api/v1/sessions/{id}[?force=true]` | Session schließen (409, solange Requests laufen, außer mit `force=true`) |
| `POST /api/v1/sessions/{id}/cancel` | laufende Query der Session abbrechen |
| `GET /api/v1/engines` | alle Engines mit Zustand, Sessions und ob ihre Spec aktuell ist |
| `GET /api/v1/engines/{id}` | eine Engine samt Sessions; mit `resetOnIdle` auch der Ausgangsstand (`baselineDatabases`) und `resetting` |
| `POST /api/v1/engines/{id}/drain` | keine neuen Sessions; die Engine endet mit ihrer letzten Session (spätestens nach `engine.drainTimeout` werden die Sessions geschlossen) |
| `DELETE /api/v1/engines/{id}` | Engine sofort beenden und ihre Sessions schließen |
| `GET /api/v1/volumes[?owner=…]` | Daten-Volumes persistenter Profile mit Größe, Zustand, letztem Start und der Engine, die sie nutzt (503, wenn diese Replika nicht Leader ist oder noch nicht alle Engines kennt) |
| `DELETE /api/v1/volumes/{name}` | Volume löschen (409, solange eine Engine des Schlüssels existiert oder ein anderer Pod den Claim mountet; 503 wie bei `GET`) |

## Metriken

`GET /metrics` auf Port 9495 liefert das Prometheus-Format ohne Token. Das Pod-Template trägt die Annotationen
`prometheus.io/scrape`, `prometheus.io/port` und `prometheus.io/path`. Mit dem Prometheus Operator:

```yaml
apiVersion: monitoring.coreos.com/v1
kind: ServiceMonitor
metadata:
  name: quackmux
  namespace: quackmux
spec:
  selector:
    matchLabels:
      app.kubernetes.io/name: quackmux
      app.kubernetes.io/component: gateway
  endpoints:
    - port: admin
      path: /metrics
```

Läuft Prometheus in einem anderen Namespace, braucht die Policy `quackmux-gateway` in
`base/networkpolicy.yaml` für Port 9495 zusätzlich einen `namespaceSelector` (Beispiel im Kommentar der Datei).

Mit `overlays/ha` zeigt der Service nur auf den Leader; ein `ServiceMonitor` sammelt dann nur dessen Metriken.
Für alle Replikas einen `PodMonitor` verwenden (die Annotationen `prometheus.io/*` wirken ohnehin pro Pod):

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

| Metrik | Bedeutung |
|---|---|
| `quackmux_sessions{share_level,profile}` | offene Sessions |
| `quackmux_sessions_opened_total{share_level,profile,adopted}` | geöffnete Sessions (`adopted`: nach einem Neustart übernommen) |
| `quackmux_sessions_closed_total{reason}` | geschlossene Sessions, z. B. `client disconnect`, `idle timeout`, `heartbeat lease expired`, `engine` |
| `quackmux_engines{state,share_level,profile}` | Engines je Zustand (`STARTING`, `READY`, `DRAINING`, `FAILED`, `TERMINATING`, Warm-Pool: `WARM_…`) |
| `quackmux_engine_starts_total{profile,result}`, `quackmux_engine_start_seconds{profile}` | Engine-Starts und ihre Dauer |
| `quackmux_engines_terminated_total{reason}` | beendete Engines (`idle`, `drained`, `failed`, `expired`: Gateway-Deadline abgelaufen, `admin`, `handover`: Engine mit `share_level=connection`, auf deren Start ein `ATTACH` wartete, als die Leader-Rolle endete; der nächste Leader öffnet für den Handshake eine eigene …) |
| `quackmux_orphan_sweeps_total{result}`, `quackmux_orphaned_connections_closed_total` | nach einem Neustart oder einer Übernahme geprüfte Engines (`ok`; `failed`: Listing oder Heartbeat gescheitert; `skipped`: Engine beendet, Listing vom Autorisierungs-Makro abgelehnt oder Lease nicht frisch) und die verwaisten Verbindungen, die die Engines dabei entfernt haben ([Neustarts und verwaiste Verbindungen](#neustarts-und-verwaiste-verbindungen)) |
| `quackmux_requests_total{type,outcome}`, `quackmux_request_seconds{type}` | Quack-Requests nach Nachrichtentyp und Ergebnis. Mit HA zählt eine Replika, die einen Request an die bedienende weiterleitet (Follower, übergebender Leader), ihn mit `outcome="relayed"`: Die Antwort der bedienenden Replika erreichte den Client; die zählt denselben Request noch einmal mit ihrem eigenen Ergebnis. `relay_failed`: Das Weiterleiten scheiterte, nachdem der Request hinausgegangen war, oder die Antwort brach ab; der Client bekam einen Fehler, und der Request kann gelaufen sein. Ebenso, wenn das Weiterleiten aus einem anderen Grund als der Zeit scheiterte, bevor etwas hinausging (etwa ein anderes TLS-Zertifikat, der Shutdown); dann lief der Request nicht, und die Meldung sagt das. `held_timeout`: Der Request wartete auf eine bedienende Replika, und binnen `ha.handoverTimeout` bediente keine (oder die Übergabe gab auf); er lief nicht. `not_leader` (ein schon weitergeleiteter Request erreichte eine Replika, die nicht führt, etwa während eines Leader-Wechsels) und `not_ready` (ebenso bei einer Replika, die startet, zurücktritt oder übergibt, und ohne HA beim Herunterfahren) bekommt mit HA meist nur das weiterleitende Gateway zu sehen (die Antwort trägt den Header `X-Quackmux-Not-Ready: 1`, nur dann wiederholt es), und es versucht es erneut. `ok_local`: Ein Heartbeat oder `DISCONNECT` einer eigenen Session, den eine Replika beantwortete, während sie nicht bediente (übergebender Leader). Alarm bei jedem Anstieg von `held_timeout` oder `relay_failed`: Dann haben Clients bei einer Übergabe Fehler gesehen. |
| `quackmux_hold_seconds{result}` | nur mit HA: wie lange Quack-Requests auf einer Replika, die nicht bedient (Follower, startender, zurücktretender oder übergebender Leader), gewartet haben, bis eine bediente: `relayed` (an sie weitergeleitet), `local` (diese Replika bediente selbst, oder sie beantwortete einen Heartbeat oder ein `DISCONNECT` einer eigenen Session doch selbst, nachdem die Weiterleitung nicht binnen 1 s durchkam oder scheiterte; sofort lokal beantwortete zählen hier nicht, nur in `quackmux_requests_total{outcome="ok_local"}`), `timeout` (keine binnen `ha.handoverTimeout`, oder die Übergabe gab auf), `relay_failed` (das Weiterleiten scheiterte aus einem anderen Grund, der Request lief nicht), `client_gone`. Bei einer Übergabe ist das die Verzögerung, die Clients sehen. |
| `quackmux_relay_seconds{result}` | nur mit HA: Dauer des Weiterleitens an die bedienende Replika, Warten auf sie und Wiederholungen eingeschlossen: `relayed`, `relay_failed` (der Request ging hinaus, und es kam keine vollständige Antwort zurück: Verbindung oder Antwort brach ab oder ein anderer HTTP-Status; scheiterte das Weiterleiten, bevor etwas hinausging, etwa am Zertifikat oder am Shutdown, zählt es hier anders als in `quackmux_requests_total` und `quackmux_hold_seconds` als `not_sent`), `not_sent` (nicht weitergeleitet: diese Replika beantwortete den Request selbst, auch mit einem Fehler, oder bediente ihn, sobald sie selbst bediente; beim Nachfolger lief er nicht, außer ein Heartbeat oder `DISCONNECT` einer eigenen Session, dessen Weiterleitung keine Antwort brachte), `client_gone`, `client_error` (der Client brach seinen Request ab) |
| `quackmux_bytes_total{direction}` | durchgereichte Bytes (`in`: Client→Engine, `out`: Engine→Client) |
| `quackmux_connect_failures_total{reason}`, `quackmux_auth_failures_total{method}` | gescheiterte Handshakes nach Grund (`malformed`, `version`, `loop`: Verbindung einer Engine, siehe [Schleifenschutz](#engines-die-ein-gateway-anhängen-schleifenschutz), `options`, `auth`, `denied`, `limit`, `engine`, `engine_error`: Engine lehnte den Handshake ab, `not_ready`: das Gateway übergibt gerade an ein anderes oder fährt herunter und konnte den Handshake nicht an das bedienende weiterleiten, ein gehaltener Handshake bekam binnen `ha.handoverTimeout` keine bedienende Replika, oder ein weitergeleiteter Handshake erreichte ein Gateway, dessen Leader-Rolle endete, während er auf seine Engine wartete (dann zählt es das empfangende Gateway, und das weiterleitende schickt ihn an den nächsten Leader), `internal`), fehlgeschlagene Authentifizierungen |
| `quackmux_query_timeouts_total{profile,result}` | Queries, die das Query-Zeitlimit abgebrochen hat (`limits.queryTimeout`, siehe Fehlersuche). `result="failed"`: Das Gateway konnte die Query nicht auf der Engine abbrechen, sie kann dort weiterlaufen; jeder Anstieg verdient einen Alarm. Requests, die das Gateway deshalb beantwortet, zählt `quackmux_requests_total` mit `outcome="query_timeout"`. |
| `quackmux_engine_resets_total{profile,result}` | Zurücksetzen von Engines mit `resetOnIdle` nach ihrer letzten Session: `clean` (nichts zu lösen), `detached` (Datenbanken gelöst), `failed` (gescheitert, Engine beendet), `unknown_baseline` (Ausgangsstand unbekannt, Engine beendet); siehe [Kataloge, die Sessions anhängen](#kataloge-die-sessions-anhängen-resetonidle) |
| `quackmux_catalog_queries_total{profile,kind,client_version}` | Katalogabfragen der Clients auf Profilen mit `catalogViews`: `kind="schemas"` und `"tables"` beim `ATTACH` und nach eigenem DDL; `"unknown"`: Abfrage einer Katalogfunktion, die `catalogViews` nicht kennt, siehe Fehlersuche. Mehr als 32 Client-Versionen zählen unter `other`, Clients ohne Version unter `none`. `client_version="adopted"`: Sessions, die ein Gateway nach seinem Neustart oder als neuer Leader (`overlays/ha`) übernommen hat (ihre Connection-ID enthält keine Version); die Warnung zur ersten unbekannten Abfrage erscheint für sie alle zusammen nur einmal. Gezählt wird nach der Konfiguration des Gateways, nicht der Engine ([Ungelöste Tabellen als Views](#ungelöste-tabellen-als-views-catalogviews), „Einschalten“). |
| `quackmux_engine_deadline_renewals_total{result}` | Verlängerungen der Gateway-Deadline von Engines ([Engines ohne Gateway](#engines-ohne-gateway-enginegatewaytimeout)): `ok`; `failed` (API-Fehler, nächste Runde versucht es wieder); `not_found` (Pod schon weg); `expired` (Deadline vorbei, nicht mehr verlängert); `disarmed` (Deadline abgeschaltet, Annotation entfernt) |
| `quackmux_engine_deadline_min_remaining_seconds` | kürzeste Restzeit einer Engine vor ihrer Verlängerung in der letzten Runde (NaN ohne Engines mit Deadline und auf Followern). Normal ist `gatewayTimeout` minus Rundenabstand (Default 6600). Alarm, wenn der Wert unter die Hälfte des kürzesten `gatewayTimeout` fällt, mit dem Default `min(quackmux_engine_deadline_min_remaining_seconds > 0) < 3600`: Dann scheitern die Verlängerungen seit knapp der halben Frist (Default etwa 1 h), und die Engines stoppen sich, wenn das so bleibt. Auf Followern und ohne Leader ist der Wert NaN, der Ausdruck schlägt dann nicht an; ein Gateway ohne Leader melden die Alarme zu `quackmux_leader_label` (HA) bzw. `up`. Engines, die sich gestoppt haben oder gleich stoppen, zählt `increase(quackmux_engine_deadline_renewals_total{result="expired"}[1h]) > 0` (einmal pro Engine), ein zweiter Alarm. |
| `quackmux_requests_in_flight`, `quackmux_is_leader` | laufende Requests; 1 auf der Replika, die bedient |
| `quackmux_leader_label`, `quackmux_leader_label_updates_total{action,result}` | nur mit HA: 1, solange der eigene Pod das Label `quackmux.io/leader` trägt (von der API bestätigt); Patches des Labels (`set`, `remove`, `remove_stale`) nach Ergebnis. Alarm (über den `PodMonitor`), wenn `max(quackmux_leader_label)` länger als eine Minute 0 ist oder fehlt: Dann bedient keine Replika, und der Service hat keinen Endpunkt. Ist dabei `max(quackmux_is_leader)` 1, findet der Leader nicht in den Dienst (Label, Engine-Registry, siehe Fehlersuche); ist es 0, führt keine Replika (Lease nicht nutzbar). Quack-Requests, die bei einem Follower ankommen, leitet er an den Leader weiter; er zählt sie mit `outcome="relayed"`. |

Das Audit-Log (`audit.enabled`, in der Base an) schreibt jede Query als JSON-Zeile mit Benutzer, Session,
Engine und gekürztem SQL ins Gateway-Log. Statements, die Zugangsdaten enthalten können, stehen dort ohne ihren
Text (`"sql":"[redacted: …]"`, `"redacted":true`): `CREATE SECRET` und alles, was `secret`, `passw`, `pwd`,
`token`, `AccountKey` oder eine SAS-Signatur (`sig=`) enthält, auch in Namen wie `s3_secret_access_key`, sowie URLs
mit Benutzer und Passwort. Das ist eine Heuristik: Behandeln Sie das Audit-Log trotzdem als vertraulich. Bricht das
Query-Zeitlimit eine Query ab, folgt eine Zeile `"msg":"query timeout"` mit derselben `clientQueryId`, dem Limit,
seiner Quelle, der Dauer und dem Ergebnis des Abbruchs (`cancel`: `cancelled` oder `failed`).

```sh
kubectl -n quackmux logs deployment/quackmux | grep '"component":"audit"'
```

Mit `overlays/ha` schreibt jeder Pod, solange er Leader ist, seine eigenen Audit-Zeilen, und
`logs deployment/quackmux` liest nur einen Pod, nicht unbedingt den Leader. Lesen Sie alle Gateway-Pods; die
Zeilen früherer Leader gehen mit deren Pods verloren, dauerhaft hält sie nur eine Log-Sammlung:

```sh
kubectl -n quackmux logs -l app.kubernetes.io/component=gateway --prefix --tail=-1 | grep '"component":"audit"'
```

## Hochverfügbarkeit (`overlays/ha`)

```sh
kubectl apply -k deploy/kubernetes/overlays/ha     # bzw. Ihr Overlay auf dieser Basis
kubectl -n quackmux rollout status deployment/quackmux
```

* Zwei Replikas wählen über die Lease `quackmux-default` einen Leader. **Beide Replikas sind ready**, Quack-Traffic
  bekommt nur der Leader: Sobald er bedienen kann (Lease frisch, Engine-Registry synchronisiert), setzt er an seinem
  Pod das Label `quackmux.io/leader=true`, und der Service `quackmux` wählt zusätzlich dieses Label aus
  (`overlays/ha/service-patch.yaml`). `kubectl rollout status`, `kubectl drain`, das PodDisruptionBudget und
  Health-Checks wie der von Argo CD verhalten sich deshalb wie bei jedem anderen Deployment (`UP-TO-DATE 2`,
  `AVAILABLE 2`).
* Ein Follower meldet sich ready, sobald er übernehmen könnte: Er bewirbt sich um die Lease (`3 × ha.retryPeriod`,
  also 6 s nach dem Start), eine Anfrage an die Lease ist gelungen (die letzte höchstens `2 × ha.leaseDuration`
  her, also 30 s), und die API hat bestätigt, dass sein Pod das Label nicht trägt. Ein Label, das ein früherer
  Container desselben Pods hinterlassen hat, entfernt er dabei. Ein Leader ist erst ready, wenn er bedient:
  Solange er die Lease verlängert, kann kein anderer übernehmen. Bis dahin nennt `/readyz` den Grund.
* **Voraussetzungen:** Das Gateway läuft als Pod und kennt dessen Namen und Namespace aus der Downward-API
  (`POD_NAME`, `POD_NAMESPACE`, wie in `base/deployment.yaml`), und seine Role erlaubt `patch` auf Pods im eigenen
  Namespace (`base/rbac.yaml`). Beim Start fragt es die API außerdem, ob es die Lease lesen und ändern (`get`,
  `update` im Namespace der Lease: `ha.namespace`, sonst der Engine-Namespace), sie anlegen, solange es sie noch
  nicht gibt (`create`; eine Role ohne `create` passt also zu einer vorher angelegten Lease), und die Engine-Pods
  auflisten und beobachten darf (`list`, `watch` im Engine-Namespace). Ohne das könnte es nie bedienen. Verneint
  die API etwas davon, startet das Gateway mit `ha.enabled` nicht und nennt den Grund; ein Rollout mit solchen
  Pods bleibt stehen, die alten bedienen weiter. Kann die API die Frage nicht beantworten, startet es mit einer
  Warnung im Log; ein Follower wird dann trotzdem erst ready, wenn er die Lease lesen konnte. Leader-Election
  außerhalb des Clusters (per Kubeconfig) ist nicht möglich.
* Leader anzeigen: `kubectl -n quackmux get pods -L quackmux.io/leader` oder
  `kubectl -n quackmux get lease quackmux-default -o jsonpath='{.spec.holderIdentity}'` (Metriken
  `quackmux_is_leader`, `quackmux_leader_label`).
* **Logs:** `kubectl -n quackmux logs deployment/quackmux` liest einen beliebigen bereiten Pod, nicht unbedingt den
  Leader. Den zeigt `kubectl -n quackmux logs -l app.kubernetes.io/component=gateway,quackmux.io/leader=true --tail=-1`,
  alle Replikas `kubectl -n quackmux logs -l app.kubernetes.io/component=gateway --prefix --tail=-1`.
* **Eigene Services:** Jeder Service, der Quack-Traffic zum Gateway leitet (etwa die LoadBalancer-Variante aus
  `base/service.yaml`), braucht im HA-Betrieb ebenfalls `quackmux.io/leader: "true"` im Selektor. Sonst landen
  Requests auch beim Follower. Der führt sie nicht selbst aus, sondern leitet sie an den Leader weiter: ein
  zusätzlicher Weg durch das Pod-Netz, gezählt als `quackmux_requests_total{outcome="relayed"}`, und eine Warnung
  im Log (höchstens einmal pro Minute): `Quack requests reach this replica, although it does not lead; it relays
  them to the leader …`. Bedient gerade kein Leader, hält der Follower die Requests bis zu `ha.handoverTimeout` an.
* **Geordnete Übergabe** (Pod löschen, Rollout, Eviction, `kubectl drain`): Der Leader übergibt, bevor er aufhört
  zu bedienen (make before break):
  1. **Halten:** Er behält sein Label und bleibt ready. Sein Pod ist `Terminating`; im EndpointSlice des Service
     steht er als nicht bereit, aber noch bedienend (`serving`), und kube-proxy schickt neue Verbindungen zu ihm,
     solange der Service keinen bereiten Endpunkt hat. Bestehende Keep-Alive-Verbindungen der Clients führen
     ohnehin zu ihm. Was dort ankommt, führt er nicht mehr aus, sondern hält es an. Heartbeats und `DISCONNECT`
     seiner eigenen Sessions beantwortet er sofort selbst, solange noch kein Nachfolger bedient; ein `ATTACH` liest
     er ganz und hält es ebenfalls an.
  2. **Lease freigeben:** gleich mit dem Signal. Der wartende Follower übernimmt bei seinem nächsten Versuch (alle
     `ha.retryPeriod` plus Jitter, bis `2,2 × ha.retryPeriod`, mit den Defaults 4,4 s), synchronisiert die
     Engine-Registry und setzt sein Label. Ein frisch gestarteter Pod bewirbt sich erst nach `3 × ha.retryPeriod`.
     Das Warten auf die Freigabe zählt zu `ha.handoverTimeout` (höchstens `ha.renewDeadline` + 1 s, nie länger als
     `ha.handoverTimeout`). Kommt die Freigabe nicht an (API-Server langsam), übernimmt der Follower erst, wenn die
     Lease abgelaufen ist. Das Label des alten Leaders entfernt er dann erst, wenn er selbst bedient und sein
     eigenes Label gesetzt ist: Bis dahin bleibt der alte Pod der Endpunkt, auf den der Service zurückfällt.
  3. **Weiterleiten:** Sobald der Nachfolger bedient (er hält die Lease, trägt das Label, ist ready und wird nicht
     gelöscht), leitet der alte Leader die gehaltenen und alle weiteren Requests an ihn weiter, an seine Pod-IP und
     den Port aus `server.listen`, ab dann auch Heartbeats und `DISCONNECT` seiner eigenen Sessions (der
     Nachfolger kann die Session schon übernommen haben; kommt die Weiterleitung, die Suche nach dem
     Nachfolger eingeschlossen, nicht binnen 1 s durch oder scheitert sie, antwortet er doch selbst, ebenso auf
     ein `DISCONNECT`, solange das Query-Zeitlimit noch eine Query der Session abbrechen muss, die er
     weiterleitet). Auch ein `ATTACH`, das noch auf den Start seiner Engine wartete, geht an den
     Nachfolger; der findet die startende Engine. Nur eine Engine mit `share_level=connection`, die der alte Leader
     für genau diesen Handshake gestartet hatte, beendet er: Der Nachfolger öffnet eine eigene Session und damit
     eine eigene Engine (`quackmux_engines_terminated_total{reason="handover"}`).
  4. **Abmelden:** Dann schaltet er Keep-Alive ab (ruhende Verbindungen schließen sofort, aktive nach ihrer
     Antwort; die Clients verbinden sich über den Service neu, jetzt zum Nachfolger) und entfernt sein Label. Bis
     kube-proxy das umgesetzt hat (höchstens einmal pro Sekunde), kommen noch neue Verbindungen beim alten Pod an.
     Er hält seinen Quack-Port deshalb noch `ha.deregistrationDelay` (Default 3 s, `0s` schaltet ab) offen und
     leitet auch deren Requests weiter; ein beendeter Pod ließe sie bis zu zwei Minuten im Verbindungsaufbau
     hängen.

  Clients merken davon nur eine Verzögerung, bis der Nachfolger bedient (meist wenige Sekunden,
  `quackmux_hold_seconds`): keine Fehlermeldung, keine abgebrochene Session, kein neues `ATTACH`. Queries, die
  beim alten Leader schon liefen, laufen dort zu Ende (Drain, unten). Ein Follower, der herunterfährt, hält nichts
  an: Er trägt kein Label und schließt seinen Port sofort.
* **Ohne Nachfolger:** `ha.handoverTimeout` (Default 20 s ab dem Signal; muss unter 30 s bleiben, dem
  `http_timeout` von Clients mit `ssl_fingerprint`) begrenzt das Warten. Bedient bis dahin keine andere Replika
  (kein bereiter Follower, fehlende Rechte, kein Platz für einen neuen Pod), gibt der alte Leader auf: Die
  gehaltenen Requests bekommen `quackmux: gateway is not ready: handing over to another gateway; no gateway served
  within ha.handoverTimeout` (`outcome="held_timeout"`; sie liefen nicht), dann folgt Schritt 4. Bis ein Gateway
  bedient, bekommen Clients Fehler. `ha.handoverTimeout` sollte mindestens `2,2 × ha.retryPeriod` + 3 s betragen
  (mit den Defaults 7,4 s): So lange kann es dauern, bis der Follower die freigegebene Lease übernommen hat und
  bedient. Darunter gibt die Übergabe oft auf, und `quackmux validate` warnt. Ein `ha.retryPeriod` über etwa 12 s
  passt deshalb nicht unter die 30 s.
* **Voraussetzung für die Übergabe ohne Lücke:** Dass der terminierende Pod Endpunkt bleibt, solange kein bereiter
  da ist, leistet kube-proxy (iptables, ipvs, nftables) ab Kubernetes 1.28; die Voraussetzung 1.30 oben deckt das
  ab. Ohne diesen Rückfall (ein älterer kube-proxy, ein CNI, das kube-proxy ersetzt und terminierende Endpunkte
  anders behandelt; nicht geprüft) hat der Service vom Signal bis zur Übernahme keinen Endpunkt, und neue
  Verbindungen scheitern in dieser Lücke (meist unter 5 s) wie früher mit „Could not connect to server“. Requests
  auf bestehenden Keep-Alive-Verbindungen hält der alte Leader auch dann an und leitet sie weiter. Ein externer
  Load Balancer mit `externalTrafficPolicy: Local` wählt die Nodes nach eigenen Health-Checks
  (`healthCheckNodePort`) aus; ob neue Verbindungen über ihn während einer Übergabe eine kurze Lücke sehen, hängt
  von diesen Checks ab und ist nicht geprüft.
* **Weiterleiten zwischen den Replikas:** Die Replikas erreichen einander direkt über die Pod-IP auf dem Quack-Port
  (die mitgelieferte NetworkPolicy lässt 9494 von überall zu; eine eigene, engere muss das erlauben). Wer
  bedient, liest das Gateway aus der Lease und dem Pod ihres Halters (`get` auf Leases und Pods, in
  `base/rbac.yaml` enthalten). Der weitergeleitete Request trägt den signierten Header `X-Quackmux-Relay` mit der
  Adresse des Clients (der Schlüssel ist vom Session-Key abgeleitet), so dass Audit-Log, Logs und Admin-API beim
  Leader den echten Client nennen; ein Request wird höchstens einmal weitergeleitet. Mit `server.tls` geht das per
  HTTPS, und jede Replika akzeptiert bei den anderen nur das eigene Zertifikat (alle mounten dasselbe Secret).
  Details: [docs/design.md](../../docs/design.md), Abschnitt 6.
* **Drain:** Danach schließt der alte Leader seinen Quack-Port und lässt die laufenden Requests, auch die
  weitergeleiteten, bis zu `server.drainTimeout` (mit HA Default 9 min) auslaufen, während der Nachfolger schon
  bedient. Die Frist zählt ab dem Schließen des Ports, nicht ab dem Signal. Kurz vor ihrem Ende (ein Viertel der Frist, höchstens 5 s vorher)
  bekommen Queries, die noch auf ihre Engine warten, einen Fehler und werden auf der Engine abgebrochen, damit
  libcurl sie nicht unbemerkt ein zweites Mal sendet: `quackmux: the gateway is shutting down; the query was
  cancelled and may not have run. Run it again.` Was am Ende der Frist noch läuft, bricht ab. Das
  Query-Zeitlimit bricht auf dem alten Leader eine Query nur noch über ihre eigene `query_uuid` ab (das trifft
  nichts, was der Nachfolger auf derselben Engine-Verbindung ausführt); eine Query mit `query_uuid {0,0}` bricht
  er nicht mehr ab (er hält keine frische Lease), sie läuft dort höchstens bis kurz vor Ende von
  `server.drainTimeout`.
* **Grace-Period:** `terminationGracePeriodSeconds: 600` (`overlays/ha/deployment-patch.yaml`) muss
  `ha.handoverTimeout` + 2 s (Entfernen des Labels) + `ha.deregistrationDelay` + `server.drainTimeout`
  (20 s + 2 s + 3 s + 9 min = 565 s) mit Reserve abdecken, sonst beendet das Kubelet das Gateway mitten im
  Drain. Länger als 600 s hilft nicht: Der Cluster-Autoscaler beendet Pods auf einem Node, den er entfernt,
  spätestens nach 600 s (`--max-graceful-termination-sec`). `quackmux validate` warnt, wenn die Summe plus 10 s
  darüber liegt. Wer `server.drainTimeout` ändert, ändert die Grace-Period mit.
* **Ausfall des Leaders** (Node weg, Prozess hängt): Der Follower übernimmt, wenn die Lease abgelaufen ist
  (`ha.leaseDuration`, 15 s, plus Retry; in kind gemessen: 16–20 s). Sobald er bedient und der Service ihn nennen
  kann (sein eigenes Label ist gesetzt und sein Pod Ready), entfernt er das Label vom Pod des alten Leaders, damit
  der Service diesen nicht weiter nennt, auch wenn dessen Node nicht mehr antwortet und der Pod noch bis zu 50 s
  als ready gilt (`node-monitor-grace-period`).
  Kann ein Leader die Lease nicht verlängern, beendet sich sein Prozess (Log `lost leadership`) und startet als
  Follower neu. Anders als bei der geordneten Übergabe meldet er sich dabei nicht wieder ready und behält sein
  Label nicht (`/readyz`: `shutting down`); Requests, die ihn noch erreichen, hält er bis `ha.handoverTimeout` an
  und leitet sie an den neuen Leader weiter. Wacht ein eingefrorener Leader wieder auf, tritt er
  zurück, ohne Sessions zu schließen, die Lease des neuen Leaders anzutasten oder sein Label wieder zu setzen;
  bis zum Neustart meldet er sich nicht ready (auch nicht, während er den neuen Leader sucht, an den er
  weiterleitet), danach ist er ein bereiter Follower. Clients, deren Verbindung noch zum eingefrorenen Pod führt,
  warten, bis er aufwacht oder neu gestartet wird; aufgewacht leitet er ihre Requests an den neuen Leader weiter.
* In allen Fällen findet der neue Leader die Engines wieder und übernimmt die Sessions mit deren nächstem
  Heartbeat oder Request. Die Sessions überleben. Nach einem Ausfall (nicht bei einer geordneten Übergabe) scheitern
  die Requests, die beim alten Leader liefen, und in der Lücke ohne Endpunkt bis zur Übernahme neue Verbindungen
  mit „Could not connect to server“; diese laufen nicht und können wiederholt werden.
* Geprüft mit [test/e2e/kind/ha.sh](../../test/e2e/kind/ha.sh): Übergabe, eingefrorener Leader, Rollout,
  PodDisruptionBudget und ein Rollout von Pods, die die Lease nicht nutzen dürfen, mit angehängten
  DuckDB-2.0-Clients. Halten und Weiterleiten bei der Übergabe prüft das Skript ebenfalls: Löschen des Leaders,
  Rollout und Räumung per Eviction-API wie bei `kubectl drain` unter Last, ohne Lücke und ohne fehlgeschlagene
  Query (h2, h4, h5), eine lange Query und ein `ATTACH` während des Engine-Starts (h7, h8), Weiterleiten durch
  den Follower (h1). Ein echtes `kubectl drain` eines Nodes prüft kind nicht (das Cluster hat nur einen Node).
* Eine bevorzugte `podAntiAffinity` verteilt die Replikas auf verschiedene Nodes.
* `overlays/ha/config.yaml` ersetzt `base/config.yaml` vollständig. Halten Sie beide Dateien bis auf
  `server.drainTimeout` und den Abschnitt `ha` gleich.

**Rollout (neues Image, neue Konfiguration):** `kubectl apply -k …` genügt, `kubectl rollout status` meldet Erfolg
(in kind nach 13–17 s). Mit `maxSurge: 1` und `maxUnavailable: 0` startet Kubernetes zuerst einen neuen Pod
und wartet, bis er als Follower ready ist. Dann entfernt es den alten Follower: Der Leader gibt seinem Pod höhere
Löschkosten (`controller.kubernetes.io/pod-deletion-cost`; ein Wert aus dem Pod-Template wird überschrieben),
deshalb geht er nicht zuerst. Ist auch der zweite neue Pod ready, endet der alte Leader und übergibt an einen der
neuen Pods. Die Lease wechselt je Rollout genau einmal (solange der Rollout die Lease nicht selbst ändert, siehe
unten); es sind immer mindestens zwei Replikas ready, kurzzeitig laufen drei Pods. Fehlt im Cluster der Platz für
einen dritten Gateway-Pod, setzen Sie im eigenen Overlay `maxSurge: 0` und `maxUnavailable: 1`: Dann geht zuerst
der Follower, und bis sein Ersatz ready ist, gibt es keinen Standby.

`kubectl rollout status` meldet Erfolg, sobald der alte Leader zu enden beginnt, also vor der Übergabe: Erst dann
gibt er die Lease frei, und ein neuer Pod übernimmt (meist nach einigen Sekunden, bis etwa 4,4 s plus Sync und
Label). Bis dahin hält der alte Leader die Requests an und leitet sie danach weiter (siehe „Geordnete
Übergabe“). Seine laufenden Requests lässt er danach noch auslaufen (höchstens `server.drainTimeout`); so lange
bleibt sein Pod `Terminating`. Ein Test gleich nach dem Rollout (Smoke-Test, PostSync-Hook von Argo CD) sieht
deshalb höchstens die Verzögerung der Übergabe. Nur ohne den Rückfall von kube-proxy auf terminierende Endpunkte
(siehe „Voraussetzung für die Übergabe ohne Lücke“) wartet er zuerst auf einen bereiten Endpunkt:

```sh
until kubectl -n quackmux get endpointslices -l kubernetes.io/service-name=quackmux \
    -o go-template='{{range .items}}{{range .endpoints}}{{if .conditions.ready}}{{index .addresses 0}}{{"\n"}}{{end}}{{end}}{{end}}' |
    grep -q .; do sleep 1; done
```

**Erster Rollout von einem Gateway bis 0.2.x:** Die Übergabe dieses Rollouts führt noch der alte Leader aus, also
nach dem alten Ablauf: Er entfernt sein Label, bevor er die Lease freigibt, und bis der neue Pod übernommen hat,
hat der Service keinen Endpunkt (wenige Sekunden; neue Verbindungen scheitern mit „Could not connect to server“).
Alte Follower gibt es dann nicht mehr (der Rollout entfernt sie vor dem Leader), und Requests, die den alten Leader
noch erreichen, bekommen `quackmux: gateway is not ready: shutting down`. Ab dem nächsten Rollout übergibt das
Gateway wie oben beschrieben.

**Lease nicht per Rollout ändern:** Die Lease ergibt sich aus `ha.namespace` (sonst dem Engine-Namespace, also
`provider.kubernetes.namespace` oder dem Namespace des Gateways) und `ha.leaseName` (sonst `quackmux-` und
`provider.kubernetes.instance`). Ändert ein Rollout eines davon, bewirbt sich der erste neue Pod um eine andere,
freie Lease und führt nach `3 × ha.retryPeriod` neben dem alten Leader; beide setzen ihr Label und bedienen.
Solche Änderungen nur wie beim Umstieg von der Base: erst auf 0 skalieren, dann anwenden.

**Node-Wartung:** `kubectl drain` braucht keine Vorbereitung. Das PodDisruptionBudget (`minAvailable: 1`) lässt
die Räumung des Leaders zu, solange der Follower ready ist; der Leader übergibt dann wie beim Löschen. Die letzte
bereite Replika räumt es nicht: `kubectl drain` wartet, bis der Ersatz-Pod ready ist. Nicht bereite Pods dürfen
immer gehen.

**Umstieg von der Base:** Zuerst das einzelne Gateway stoppen, damit nie ein Gateway ohne Leader-Election
neben einem Leader läuft:

```sh
kubectl -n quackmux scale deployment/quackmux --replicas=0
kubectl apply -k deploy/kubernetes/overlays/ha
```

**Umstieg von einem Stand ohne Leader-Label** (frühere Fassungen von `overlays/ha`, in denen nur der Leader ready
ist): Ab dem `kubectl apply` wählt der Service nur noch Pods mit dem Label aus, und die alten Pods setzen es nie.
Ein Rollout ließe den Service deshalb bis zu seinem Ende ohne Endpunkt (in kind 15–19 s). Gehen Sie wie beim
Umstieg von der Base vor (erst auf 0 skalieren, dann anwenden): Dann fehlt der Endpunkt nur, bis ein neuer Pod
führt (Start und `3 × ha.retryPeriod`). Ergänzen Sie im selben Schritt den Selektor eigener Services.

**Zurückrollen auf einen Stand ohne Leader-Label:** das alte Overlay anwenden (`kubectl apply -k` mit dem alten
Stand), wieder erst nach dem Skalieren auf 0. Das entfernt auch den Selektor `quackmux.io/leader` aus dem Service.
`kubectl rollout undo` oder `kubectl set image` genügen nicht: Der Service behielte den Selektor, und sobald ein
alter Pod führt, hätte er keinen Endpunkt mehr. Ein älteres Gateway lehnt außerdem `ha.deregistrationDelay`,
`ha.handoverTimeout` und `server.drainTimeout` in der Konfiguration ab (auch Gateways bis 0.2.x kennen weder
`ha.handoverTimeout` noch `server.drainTimeout`, nur `server.shutdownTimeout`).

## Entwicklung mit kind (`overlays/dev`)

`auth.mode: none`, Admin-API ohne Token, kleine Ressourcen (Gateway bis 512 MiB, Engines 100m/256 MiB/256 MiB
Platte angefordert, bis 1 CPU/1 GiB/4 GiB Platte, davon bis 2 GiB Auslagerung), höchstens 8 Engines, Debug-Logs im
Textformat. Das Profil `persistent` (`TOKEN 'dev?user=alice&profile=persistent'`) gibt jedem Benutzer ein Volume
von 1 GiB aus der Default-StorageClass von kind. Das Profil `sized` erbt von `default` (`extends`), hat kein
CPU-Limit, zwei Threads und höchstens eine Engine pro Benutzer (`maxEnginesPerUser`); die End-to-End-Tests prüfen
daran die [Engine-Größen](#engine-größen). Die fünf Größen von `base` gibt es im Dev-Overlay nicht, sie passen
nicht in einen kind-Cluster auf einem Laptop. **Nur auf dem eigenen Rechner verwenden:** Jeder Client darf sich
jeden Benutzernamen aussuchen.

Ein kind-Node meldet als ephemeren Speicher die Größe der Platte des Hosts, nicht ihren freien Platz
(`kubectl get nodes -o custom-columns=NAME:.metadata.name,EPHEMERAL:.status.allocatable.ephemeral-storage`). Die
Requests der Engines (zusammen höchstens 2 GiB) passen deshalb praktisch immer; eine auslagernde Engine braucht den
Platz aber wirklich ([Plattenplatz für Auslagerungen](#plattenplatz-für-auslagerungen)).

```sh
kind create cluster --name quackmux
docker build -t quackmux/quackmux:dev .                       # Gateway (Dockerfile im Repository-Root)
docker build -t quackmux/duckdb-engine:2.0.0 images/engine    # Engine
kind load docker-image --name quackmux quackmux/quackmux:dev quackmux/duckdb-engine:2.0.0
kubectl apply -k deploy/kubernetes/overlays/dev
kubectl -n quackmux rollout status deployment/quackmux
kubectl -n quackmux port-forward svc/quackmux 9494:9494 9495:9495
```

Jedes Token ist gültig, den Benutzer wählt die Option `user`:

```sql
CREATE SECRET (TYPE quack, TOKEN 'dev?user=alice', SCOPE 'quack:localhost:9494');
ATTACH 'quack:localhost:9494' AS lake;
```

```sh
curl -s http://localhost:9495/api/v1/engines        # ohne Token
```

Mit `imagePullPolicy: IfNotPresent` nutzt kind die geladenen Images und zieht nichts nach. Nach einem Neubau
`kind load` wiederholen und
`kubectl -n quackmux rollout restart deployment/quackmux`. Laufende Engines behalten ihr altes Image, bis sie
enden; `kubectl -n quackmux delete pod -l app.kubernetes.io/component=engine` beendet sie sofort (ihre Clients
müssen neu attachen). Die End-to-End-Tests in [test/e2e/kind](../../test/e2e/kind) nutzen dieses Overlay.

## Konfiguration ändern

* `base/config.yaml` (und `overlays/ha/config.yaml`) bearbeiten oder im eigenen Overlay per
  `configMapGenerator` mit `behavior: replace` eine eigene Datei einsetzen.
* Vorher prüfen: `quackmux validate -config meine-umgebung/config.yaml`. Unbekannte Felder sind Fehler. Ohne
  Cluster prüft `validate` auch, was das Gateway beim Start ablehnen würde: Provider-Einstellungen, jedes Profil
  einmal als Pod gerendert, Lease-Name und Timings der Leader-Election. Token- und Secret-Dateien liest es nicht.
* `kubectl apply -k …` erzeugt eine neue ConfigMap (neuer Hash) und rollt das Gateway neu aus (Base: kurze
  Unterbrechung bis zu `server.drainTimeout` plus Start, Sessions bleiben; HA: Übergabe an einen Nachfolger,
  siehe oben). Die alten ConfigMaps und Secrets mit Hash-Suffix bleiben liegen; `kubectl rollout undo` braucht
  sie. Löschen Sie sie erst, wenn Sie nicht mehr zurückrollen wollen.
* Die Zeiten beim Herunterfahren, in ihrer Reihenfolge ([Hochverfügbarkeit](#hochverfügbarkeit-overlaysha)):
  `ha.handoverTimeout` (nur HA, Default 20 s, muss unter 30 s bleiben, sollte mindestens
  `2,2 × ha.retryPeriod` + 3 s sein): so lange hält ein Leader Requests an und wartet auf einen Nachfolger,
  gezählt ab dem Signal, die Freigabe der Lease eingeschlossen; danach bekommen die gehaltenen Requests einen
  Fehler. Dann entfernt er sein Label (höchstens 2 s). `ha.deregistrationDelay` (nur HA, Default 3 s, `0s`
  schaltet ab): so lange hält er seinen Port danach noch offen und leitet weiter, was ankommt.
  `server.drainTimeout` (Default 30 s, mit HA 9 min): so lange dürfen laufende Requests danach noch laufen,
  gezählt ab dem Schließen des Ports.
* `server.drainTimeout` und `terminationGracePeriodSeconds` gehören zusammen: Die Grace-Period muss
  `server.drainTimeout` (mit HA zusätzlich `ha.handoverTimeout`, 2 s für das Entfernen des Labels und
  `ha.deregistrationDelay`) mit Reserve abdecken. Die Base hat 30 s und 45 s (`base/deployment.yaml`),
  `overlays/ha` 9 min und 600 s. Ohne HA ist jede Sekunde des Drains bei einem Rollout Ausfall für alle Clients;
  wer lange Queries auslaufen lassen will, nimmt `overlays/ha`. Der frühere Name `server.shutdownTimeout` gilt
  weiter, wenn `server.drainTimeout` fehlt; `validate` warnt dann und empfiehlt den neuen Namen.
* Mit `overlays/ha` ändern `ha.namespace`, `ha.leaseName`, `provider.kubernetes.instance` und, ohne
  `ha.namespace`, `provider.kubernetes.namespace` die Lease: nicht per Rollout, sondern wie beim Umstieg (siehe
  „Hochverfügbarkeit“, „Lease nicht per Rollout ändern“).
* Mit `auth.mode: jwt` kennt das Gateway nach einem Rollout (und jedem Failover) die Gruppen der übernommenen
  Sessions nicht, sie stehen nur im Token des `ATTACH`. Overrides nach `groups`, die `queryTimeout` setzen, gelten
  für diese Sessions dann nicht mehr, ihre Queries bekommen das Limit des nächsten passenden Overrides, des Profils
  oder `limits.queryTimeout`; `validate` warnt davor. Mit `static` und `none` liest das Gateway die Gruppen aus der
  aktuellen Benutzerdatei bzw. `auth.none.defaultGroups`; Änderungen dort gelten dann auch für offene Sessions.
* Geänderte Profile: Engines mit der alten Spec gehen auf DRAINING (`engine.replaceOnSpecChange`). Neue
  Sessions bekommen neue Engines, bestehende laufen auf der alten weiter, höchstens `engine.drainTimeout`.
  Persistente Profile: Die alte Engine nimmt weiter Sessions an, bis sie keine mehr hat (spätestens
  `engine.drainTimeout`); erst dann startet die neue ([Persistente Daten](#persistente-daten)).
* Anderer Namespace: `namespace` im eigenen Overlay setzen (Kustomize benennt den Namespace um und passt die
  RoleBinding an) und `provider.kubernetes.namespace` in der Konfiguration ändern oder weglassen; ohne Angabe
  starten die Engines im Namespace des Gateways. Die Daten-Volumes persistenter Profile liegen im Namespace der
  Engines: Im neuen bekommt jeder Schlüssel ein neues, leeres Volume, die alten bleiben im alten Namespace
  ([Persistente Daten](#persistente-daten)).

## Neustarts und verwaiste Verbindungen

Fährt das Gateway herunter (Rollout, gelöschter Pod, Räumung eines Nodes), meldet es sich ab, führt nichts Neues
mehr aus und wickelt zuerst alles Laufende ab. Erst danach endet es:

1. Abmelden: Ohne HA meldet `/readyz` sofort `shutting down`. Mit `overlays/ha` übergibt der Leader zuerst: Er
   bleibt ready und Endpunkt des Service, gibt die Lease frei, hält neue Requests an und leitet sie an den
   Nachfolger weiter, sobald der bedient. Erst dann entfernt er sein Label und leitet noch
   `ha.deregistrationDelay` lang weiter, was ankommt ([Hochverfügbarkeit](#hochverfügbarkeit-overlaysha)).
2. Nichts Neues: Es schließt den Quack-Port und ruhende Keep-Alive-Verbindungen. Neue Verbindungen erreichen mit
   `overlays/ha` den Nachfolger; ohne HA scheitern sie, bis das neue Gateway läuft (`Recreate`).
3. Abwickeln: Laufende Requests dürfen noch bis zu `server.drainTimeout` laufen, gezählt ab dem Schließen des
   Ports (Base 30 s, `overlays/ha` 9 min). Kurz vor Ablauf bekommen Queries, die noch auf ihre Engine warten, einen
   Fehler und werden auf der Engine abgebrochen; was danach noch läuft, bricht ab. Sind alle Requests früher
   fertig, endet das Gateway früher.
4. Ende: Erst dann endet der Prozess. Engines und Sessions bleiben.

Die Grace-Period des Pods (`terminationGracePeriodSeconds`) muss das abdecken, sonst beendet das Kubelet das
Gateway mitten im Drain ([Konfiguration ändern](#konfiguration-ändern)).

Ein Neustart des Gateways (Rollout, Absturz, mit `overlays/ha` die Übernahme durch einen Follower) beendet weder
Engines noch Sessions: Die Clients schicken weiter Heartbeats, und das Gateway übernimmt ihre Sessions mit dem
ersten Request ([docs/design.md](../../docs/design.md), Abschnitt 6). Ein Client, der während der Downtime stirbt,
kommt nie wieder. Seine Verbindung bliebe auf der Engine offen, denn der Quack-Server prüft eine Lease erst, wenn
ein Request für die Verbindung kommt: auf einer geteilten Engine, die andere Sessions am Leben halten, bis zu
ihrem Ende, samt temporären Tabellen, offenen Transaktionen und einer Query, die vielleicht noch läuft.

Deshalb räumt das Gateway nach jeder Übernahme auf (`engine.closeOrphanedConnections`, Default an, außer beim
`static`-Provider):

1. Gleich nach dem Start listet es die Verbindungen jeder wiedergefundenen Engine der Share-Levels `USER`,
   `GROUP` und `SERVER` (eine `CONNECTION`-Engine endet mit ihrer Session) über eine eigene Verbindung mit dem
   Engine-Token: `SELECT connection_id FROM quack_active_connections()`.
2. Es wartet, bis die Engine-Lease jeder Verbindung abgelaufen ist, die nur der vorige Prozess am Leben hielt:
   `session.backendHeartbeatTimeout` (Default 1 h) plus `session.heartbeatGrace`, nach der Uhr. Diese Lease
   verlangt das Gateway bei jedem Handshake mit einer Engine und erneuert sie nur, solange die Session offen ist.
3. Dann schickt es jeder gelisteten Verbindung, die zu keiner offenen Session gehört, einen Heartbeat. Ist ihre
   Lease abgelaufen, entfernt die Engine sie und bricht eine Query ab, die darauf noch läuft. Läuft die Lease
   noch, verlängert die Engine sie nur. Mit HA tut das nur ein Leader mit frischer Lease.

So nimmt das Gateway keinem Client eine Verbindung, die er noch benutzen könnte: Eine Verbindung mit abgelaufener
Lease lehnt die Engine bei der nächsten Nachricht ohnehin ab, ob aufgeräumt wird oder nicht. Wer nach einem
Ausfall des Gateways lange fernbleibt, wird übernommen, solange die Lease seiner Verbindung läuft (nach dem Ausfall
noch mindestens zwei Drittel von `session.backendHeartbeatTimeout`, mit den Defaults rund 40 min) und die Engine
so lange läuft, etwa wenn sein Heartbeat an der Keep-Alive-Verbindung zu einem verlorenen Node hängt, bis TCP
aufgibt (unter Linux rund 15 min), oder an einem eingefrorenen Leader, bis der neu startet. Eine Engine, auf der das
neue Gateway keine Session übernommen hat, endet allerdings schon nach `engine.idleTimeout`. Verbindungen, die andere am Leben halten (ein zweites
Gateway an derselben Engine, ein Client, der die Engine direkt erreicht), bleiben unberührt.

Grenzen:

* Verwaiste Verbindungen bleiben bis zum Aufräumen bestehen, mit den Defaults also gut eine Stunde lang. Ein
  kürzerer `session.backendHeartbeatTimeout` räumt früher auf, verkürzt aber auch die Zeit, in der ein Client nach
  einem Ausfall zurück sein muss: Kommt er nach Ablauf der Lease, lehnt die Engine seine Verbindung ab, mit oder
  ohne Aufräumen (`quackmux: session closed: the engine no longer knows this connection. DETACH and ATTACH again
  to reconnect.`).
* Hat der vorige Prozess eine längere `session.backendHeartbeatTimeout` verwendet, läuft die Lease mancher
  verwaisten Verbindung beim Heartbeat noch; die Engine verlängert sie, und sie bleibt bis zum Aufräumen nach dem
  nächsten Neustart.
* Startet das Gateway vor dem Aufräumen erneut, beginnt die Wartezeit von vorn.
* DuckDB v2.0.0 listet höchstens 2048 Verbindungen je Engine; darüber scheitert `quack_active_connections()`, und
  das Gateway räumt die Engine nicht auf (Warnung im Log).
* Eine gehärtete Engine mit `quackmux_authorize` lehnt das Listing ab, und ihre verwaisten Verbindungen bleiben.
  Die Variante `quackmux_authorize_listing` lässt es durch, gibt damit aber jeder Session die Verbindungs-IDs der
  Engine ([Gehärtete geteilte Engines](#gehärtete-geteilte-engines)).
* Engines des `static`-Providers gehören nicht dem Gateway; dort räumt es nur mit
  `engine.closeOrphanedConnections: true` auf. Verbindungen, die andere Gateways oder Clients am Leben halten,
  lässt es auch dann stehen.
* Ältere Gateways kennen `engine.closeOrphanedConnections` nicht und lehnen eine Konfiguration damit ab: Vor einem
  Rollback des Gateways muss das Feld heraus.

Das Log zeigt je Engine `closed orphaned connections` mit `closed` (von der Engine entfernt), `kept` (Lease lief
noch) und `adopted` (Verbindungen offener Sessions, nicht angefasst); die Metriken stehen unter
[Metriken](#metriken).

## Engines ohne Gateway (`engine.gatewayTimeout`)

Engines gehören dem Gateway: Es startet sie, verteilt die Sessions und beendet sie im Leerlauf. Ist kein Gateway
mehr da, beendet sie niemand. Das passiert nach `helm uninstall` oder `kubectl delete -k`, bei 0 Replikas und in
einer Crash-Schleife. `engine.maxLifetime` ist per Default aus, und nach einer Deinstallation laufen die Engines
sogar ohne die NetworkPolicies weiter. Deshalb stoppen sich Engines selbst, wenn kein Gateway sie mehr verlängert:

1. Beim Start einer Engine schreibt das Gateway eine Deadline (jetzt + `engine.gatewayTimeout`, Unix-Sekunden) in
   die Annotation `quackmux.io/gateway-deadline` des Pods. Ein Downward-API-Volume zeigt sie der Engine als Datei
   `/var/run/quackmux/gateway/deadline` (Variable `QUACKMUX_GATEWAY_DEADLINE_FILE`).
2. Das Gateway verlängert die Deadline aller seiner Engines in Runden, gleich nach dem Start und dann alle
   `gatewayTimeout / 12` (mindestens 1 min, höchstens 10 min; mit dem Default alle 10 min). Mit HA tut das nur der
   Leader mit frischer Lease. Die Runden laufen über einen eigenen API-Client mit 5 Requests/s, damit sie keine
   Engine-Starts aufhalten; 1000 Engines brauchen also gut 3 min. Dauert eine Runde länger als der Rundenabstand,
   beginnt die nächste sofort, und das Gateway warnt im Log. Bei kurzen Fristen begrenzt das die Zahl der Engines:
   In `gatewayTimeout` − 2 min muss eine Runde alle schaffen, bei 5 min also höchstens etwa 900 Engines.
3. Der Entrypoint des Engine-Images prüft die Datei alle 30 s. Ist die Deadline vorbei, stoppt er DuckDB wie bei
   `SIGTERM` (`quack_stop`, Checkpoint einer Datenbankdatei, Exit-Code 0). Der Pod endet als `Succeeded` mit der
   Meldung `gateway deadline passed at …` ([images/engine/README.md](../../images/engine/README.md),
   „Gateway-Deadline“).

Ohne Gateway endet eine Engine also zwischen `gatewayTimeout` minus Rundenabstand und `gatewayTimeout`, nachdem
das letzte Gateway weg ist, plus bis zu 1,5 min, bis Kubelet und Prüfintervall nachziehen. Mit den Defaults sind das 1 h
50 min bis 2 h.

**Default:** 2 h, mindestens das Doppelte von `session.backendHeartbeatTimeout`. Sessions überstehen einen Ausfall
des Gateways nur, solange die Engine-Lease ihrer Verbindung läuft (`session.backendHeartbeatTimeout`, Default 1 h,
siehe [Neustarts und verwaiste Verbindungen](#neustarts-und-verwaiste-verbindungen)). Danach lehnt die Engine
ihre Verbindungen ohnehin ab, und ein zurückkehrendes Gateway beendet sie nach `engine.idleTimeout`. Eine
Engine, die sich später stoppt, nimmt also niemandem etwas weg. Der Faktor 2 lässt Luft für den Rundenabstand,
den Kubelet und einen langsamen API-Server. Kürzere Werte ab 5 min sind erlaubt. Das Gateway warnt beim Start,
wenn eine Engine stoppen könnte, während ihre Sessions noch zurückkommen könnten: `gatewayTimeout` −
Rundenabstand − 2 min ≤ `session.backendHeartbeatTimeout` + `session.heartbeatGrace`.

```yaml
engine:
  gatewayTimeout: 2h      # 0 schaltet ab
profiles:
  batch:
    gatewayTimeout: 6h    # eigener Wert für ein Profil; 0 schaltet für dieses Profil ab
```

Die Deadline gehört nicht zum Spec-Hash: Eine Änderung ersetzt keine Engines, die nächste Runde verwendet den neuen
Wert. Mit `0` entfernt das Gateway die Annotation laufender Engines in der nächsten Runde (Log
`disarmed the gateway deadline of an engine`); sie laufen dann ohne Deadline weiter. Engines aus einem Profil, das
schon beim Start keine Deadline hatte, bekommen auch später keine.

Was zu beachten ist:

* **Verlängerungen, die scheitern, beenden Engines.** Erreicht das Gateway den API-Server länger als
  `gatewayTimeout` minus Rundenabstand nicht, oder fehlt ihm das Recht `patch` auf Pods (`base/rbac.yaml` hat es),
  dann stoppen sich die Engines samt Sessions, obwohl das Gateway läuft. Ohne API-Server startet es allerdings
  ohnehin keine Engines mehr. Jeder gescheiterte Versuch steht als Warnung im Log. Ist bei einer Engine mehr als
  die halbe Frist verstrichen, schreibt das Gateway ab seiner zweiten Runde als Leader einen Error. Die [Metriken](#metriken) eignen sich für einen
  Alarm.
* **Uhren.** Die Deadline ist eine Wall-Clock-Zeit, die der Node der Engine mit seiner Uhr vergleicht. Gateway und
  Nodes brauchen synchrone Uhren (NTP). Das Gateway warnt einmal, wenn seine Uhr mehr als eine Minute von der des
  API-Servers abweicht.
* **Engine-Image.** Nur Engines aus `duckdb-engine` ab 0.2.0 (oder einem davon abgeleiteten Image) prüfen die
  Datei. Ältere und eigene Images laufen weiter wie bisher. Kommt ein Gateway zurück, behandelt es ihre
  Engines nach Ablauf der Deadline trotzdem als ausgefallen: keine neuen Sessions, Löschen nach
  `engine.failedRetention`.
* **Sidecars** im `podTemplate` enden nicht mit der Engine, und der Pod läuft weiter, bis alle Container enden.
  Native Sidecars (`initContainers` mit `restartPolicy: Always`) beendet Kubernetes mit der Engine.
* **Eigene Mounts.** Ein `podTemplate`, das selbst etwas auf `/var/run/quackmux/gateway` (oder darunter) mountet,
  lehnt das Gateway ab, solange das Profil eine Deadline hat.
* **Kein Ersatz fürs Aufräumen.** Nach einer Deinstallation laufen Engines noch bis zu `gatewayTimeout` weiter,
  ohne NetworkPolicies. Löschen Sie sie bei der Deinstallation selbst (Helm: [Deinstallieren](../helm/quackmux/README.md#deinstallieren)).
  Pods, die sich selbst beendet haben, bleiben als `Succeeded` stehen, bis ein Gateway sie nach
  `engine.failedRetention` löscht oder Sie es tun. Ihre Token-Secrets gehen mit den Pods, Daten-Volumes
  (`persistence`) bleiben wie sonst auch.
* **Rollback.** Ältere Gateways kennen `engine.gatewayTimeout` nicht: Sie lehnen eine Konfiguration damit ab und
  verlängern keine Deadlines. Engines, die das neue Gateway gestartet hat, stoppten unter einem alten Gateway nach
  spätestens `gatewayTimeout`. Vor einem Rollback deshalb mit dem neuen Gateway `engine.gatewayTimeout: 0` (und `0`
  in Profilen mit eigenem Wert) ausrollen und eine Runde abwarten, höchstens 10 min (Log `disarmed …`, Metrik
  `result="disarmed"`). Dann das Feld entfernen und zurückrollen.

## Engines, die ein Gateway anhängen (Schleifenschutz)

Jede Session kann ihre Engine eine Verbindung zu einem Quack-Server aufbauen lassen, etwa mit
`FROM remote.query('ATTACH ''quack:quackmux.example.com:9494'' AS gw')` oder mit `quack_query`. Ist dieser Server
ein quackmux-Gateway, landet die Verbindung wieder auf einer Engine, mit dem Token derselben Person meist auf
derselben. Über den Ingress geht das auch, wenn die Engine den Service des Gateways nicht kennt.

### Fehlerbild

Gemessen in kind mit einem Gateway ohne Schleifenschutz: Eine Session einer USER-Engine legt mit dem eigenen Token
ein Secret an und hängt `quack:quackmux:9494` an.

* Das `ATTACH` gelingt ohne Fehler. Die Engine hat sich selbst angehängt: `duckdb_tables()` zeigt jede Tabelle
  zweimal, einmal in `memory` und einmal im angehängten Katalog.
* Jeder Client, der die Engine danach anhängt, sieht jede Tabelle doppelt.
* Das Gateway hält eine Session dieser Person, deren Gegenstelle der Engine-Pod selbst ist. Sie zählt bei
  `limits.maxSessionsPerUser` mit und hält die Engine belegt: `engine.idleTimeout` und `resetOnIdle` greifen erst,
  wenn `session.idleTimeout` (Default 6 h) die Session schließt, weil über sie keine Query mehr lief; Heartbeats
  zählen nicht. Fragt eine Session den angehängten Katalog ab, beginnt die Frist von vorn.
* Liegt auf der Engine ein lazy angehängter Iceberg-Katalog, scheitert schon dieses `ATTACH` mit dem
  [UNKNOWN-Fehler](#fehlerbild-lazy-angehängte-iceberg-kataloge).

### Schutz

Engines, die das Gateway startet, bekommen die Umgebungsvariable `QUACK_CLIENT_ID=quackmux-engine:<Engine-ID>`.
DuckDB übernimmt sie beim Laden der Quack-Extension als `quack_default_client_id` und schickt sie bei jedem
Verbindungsaufbau mit. Das Gateway lehnt Verbindungen mit diesem Präfix ab, bevor es sie authentifiziert: Es
startet keine Engine und öffnet keine Session. Die Session, die das `ATTACH` ausgelöst hat, bekommt:

```
Permission Error: quackmux: connections from quackmux engines are refused: a session on engine "quack-user-alice-x7k2p" attached a quackmux gateway, which would route it back to an engine
```

Das Gateway loggt `refused a connection from a quackmux engine (loop protection)` mit `engine` und `remote` und
zählt `quackmux_connect_failures_total{reason="loop"}`. Abgelehnt werden die Engines jeder quackmux-Installation,
auch einer anderen: Ob eine Verbindung über weitere Gateways zurückführt, kann das Gateway nicht erkennen.

Unter Kubernetes setzt das Gateway die Variable beim Start des Pods, außerhalb des Spec-Hashs wie die
[Gateway-Deadline](#engines-ohne-gateway-enginegatewaytimeout): Das Update auf ein Gateway mit Schleifenschutz
ersetzt keine laufenden Engines. Ein eigener Wert für `QUACK_CLIENT_ID` in `env` oder `podTemplate` eines Profils
wird ignoriert. Setzte ein Profil ihn bisher, ändert sich damit sein Spec-Hash, und das Gateway ersetzt dessen
Engines einmal wie nach jeder Profiländerung (`engine.replaceOnSpecChange`). Der Process-Provider setzt die Variable
genauso.

### Grenzen

* **Kein Sicherheitsmechanismus.** Eine Session kann die Kennung umgehen, mit `CLIENT_ID '…'` im `ATTACH` oder
  `SET quack_default_client_id`. Der Schutz fängt Versehen ab, keine Absicht. Gehärtete Engines lassen ohnehin kein
  `ATTACH` und kein `SET` einer Session zu ([Gehärtete geteilte Engines](#gehärtete-geteilte-engines)).
* **Absichtliche Verbindungen** zu einem Gateway brauchen eine eigene Kennung im `ATTACH`, etwa eine andere
  quackmux-Installation im `initSQL` eines Profils: `ATTACH 'quack:andere.example.com:9494' AS other
  (CLIENT_ID 'reporting')`. Ohne sie lehnt das Gateway auch diese Verbindung ab, und ein solches `initSQL` lässt die
  Engine nach dem Update nicht mehr starten. Zeigt die Verbindung auf dasselbe Gateway, entsteht die Schleife wieder.
* **Laufende Engines** von vor dem Update haben die Variable nicht. Geschützt ist erst ihre Nachfolgerin, nach
  `engine.idleTimeout` oder `DELETE /api/v1/engines/{id}`. Eine Engine, die schon an sich selbst hängt, bleibt belegt,
  bis `session.idleTimeout` ihre Session zu sich selbst schließt: Beenden Sie sie. Ihre Session zu sich selbst erkennen Sie in `GET /api/v1/sessions` an `remoteAddr`: über
  den Service die Pod-Adresse der Engine, über den Ingress die des Ingress-Controllers.
* **Statische Engines** (`provider: static`) startet das Gateway nicht. Setzen Sie `QUACK_CLIENT_ID=quackmux-engine:<Name>`
  dort selbst ([examples/config.static.yaml](../../examples/config.static.yaml)).
* **Eigene Images** mit einer anderen Quack-Extension oder ohne sie: Nur die Quack-Extension von DuckDB 2.0 liest
  `QUACK_CLIENT_ID`.

Eine NetworkPolicy hilft hier nicht: Der Quack-Port des Gateways ist für alle Clients offen und muss es sein, und
der Weg über den Ingress oder einen Load Balancer führt von außen zurück. Pod-Adressen in `ipBlock`-Regeln wertet
nicht jedes CNI aus. Auch die Absenderadresse taugt nicht: NAT und Ingress verbergen die Engine.

## Persistente Daten

Engines halten ihren Zustand standardmäßig im Speicher (`database: ":memory:"`) und verlieren ihn mit dem Pod.
Für Daten, die bleiben sollen, gibt es drei Wege.

### Ein Volume pro Engine-Schlüssel (`persistence`)

Mit `profiles.<name>.persistence` bekommt jeder Engine-Schlüssel des Profils ein eigenes PersistentVolumeClaim:
bei `USER` jeder Benutzer, bei `GROUP` jede Gruppe, bei `SERVER` das ganze Profil, jeweils pro Subdomain. Das
Gateway legt den Claim beim ersten `ATTACH` an, bevor es den Pod startet, und mountet ihn unter `/data`. Die
Datenbank ist dann `/data/engine.duckdb`.

```yaml
profiles:
  personal:
    description: "Eigene Datenbank pro Benutzer"
    allowedShareLevels: [USER]
    allowedSubdomains: [default]
    persistence:
      size: 10Gi
      # storageClassName: fast-ssd      # ohne Angabe: die Default-StorageClass des Clusters
      # accessMode: ReadWriteOncePod    # Default; ReadWriteOnce, wenn die StorageClass kein RWOP kann
      # mountPath: /data
      # labels: {}                      # zusätzlich am Claim, etwa für Backup-Werkzeuge
      # annotations: {}
```

```sql
CREATE SECRET (TYPE quack, TOKEN 'mein-token?profile=personal', SCOPE 'quack:quackmux.example.com:9494');
ATTACH 'quack:quackmux.example.com:9494' AS meine (DISABLE_SSL true);
CREATE TABLE meine.notizen AS SELECT 'bleibt erhalten' AS text;
```

Regeln, die `quackmux validate` und der Start des Gateways prüfen:

* nur mit `provider.type: kubernetes`;
* `allowedShareLevels` muss gesetzt sein und darf `CONNECTION` nicht enthalten: Jede Session bekäme ein eigenes
  Volume, das nie wieder benutzt würde;
* `allowedSubdomains` muss gesetzt sein. Jede Subdomain bekommt eigene Volumes; ohne Liste könnte ein Benutzer
  beliebig viele anlegen. Mehrere Datenbanken pro Benutzer gehören als Dateien auf sein eines Volume. Die Liste
  wirkt auch ohne `persistence`: Andere Subdomains lehnt das Gateway mit `quackmux: not permitted: …` ab;
* `pool.size: 1` und `warmPool.size: 0`;
* `size` ist Pflicht; `accessMode` ist `ReadWriteOncePod` (Default) oder `ReadWriteOnce`; `mountPath` ist ein
  absoluter Pfad außer `/` und `/tmp`;
* das `podTemplate` darf kein Volume `quackmux-data` definieren, im Engine-Container nichts auf oder unter
  `mountPath` mounten (ein Mount darunter verdeckt einen Teil des Volumes) und kein `spec.nodeName` setzen (das
  umgeht den Scheduler und damit die ReadWriteOncePod-Prüfung). Init-Container und Sidecars des Templates dürfen
  das Volume `quackmux-data` über seinen Namen einbinden;
* ist das Profil ein Default-Profil (`defaults.profile` oder `overrides[].defaults.profile`), müssen der
  jeweilige Default-Share-Level in `allowedShareLevels` und die Default-Subdomain in `allowedSubdomains` stehen;
  sonst lehnte das Gateway jede Session ohne diese Optionen ab.

Ein explizites `database` gilt weiter, auch `":memory:"` (etwa mit `ATTACH '/data/…'` im `initSQL`). Liegt es nicht
unter `mountPath`, warnen `quackmux validate` und der Start, es sei denn, `initSQL` nennt den `mountPath`: Die
Tabellen gingen sonst mit der Engine verloren. Ebenso warnen sie bei `auth.mode: none` (siehe unten).

**Nie zwei Engines auf denselben Daten.** Eine DuckDB-Datei kann nur ein Prozess schreibend öffnen. Das Gateway
startet für einen Schlüssel deshalb erst dann eine neue Engine, wenn der Pod der vorigen aus der Kubernetes-API
verschwunden ist; dann sind seine Container beendet und seine Volumes ausgehängt (wie bei einem StatefulSet).

* Ändert sich das Profil (`engine.replaceOnSpecChange`) oder erreicht die Engine `engine.maxLifetime`, nimmt sie
  weiter Sessions an, auch neue: Keine andere Engine darf die Daten öffnen. Die Admin-API zeigt dann
  `replacement pending: …`. Sobald sie keine Session mehr hat, beendet das Gateway sie, und die nächste Session
  startet die neue Engine. Nach einem Neustart des Gateways, also auch nach jeder Profiländerung, geschieht das
  frühestens nach `engine.recoveryGrace`. Spätestens `engine.drainTimeout`, nachdem die Ersetzung fällig wurde,
  schließt das Gateway die verbliebenen Sessions; deren Clients müssen neu attachen. Den Zeitpunkt vermerkt es am
  Pod (Annotation `quackmux.io/replace-due`): Neustarts und Failover des Gateways verschieben die Frist nicht.
* Ein `ATTACH`, das in diese Lücke fällt, wartet, bis die alte Engine weg ist (Checkpoint und Stopp, höchstens
  die Grace Period), und dann auf den Start der neuen. Beides zusammen zählt gegen `engine.startupTimeout`. Endet
  die alte Engine in dieser Zeit nicht, meldet der Client
  `quackmux: could not provide an engine: the previous engine of this key still holds its data volume (engine …)`.
  Das gilt auch nach `POST /api/v1/engines/{id}/drain`, bis die gedrainte Engine endet.
* Eine ausgefallene Engine (`FAILED`) beendet das Gateway sofort, wenn eine neue Session den Schlüssel braucht.
  Sonst bleibt ihr Pod wie bisher `engine.failedRetention` lang zur Analyse stehen.
* Mit Leader-Election startet nur ein Gateway mit frischer Lease eine Engine für einen solchen Schlüssel, und nur
  dieses beendet dafür eine alte. Es prüft die Lease beim `ATTACH`, vor dem Anlegen des Pods und noch einmal in dem
  Moment, in dem sein API-Client den Request abschickt, also nach dem clientseitigen Rate-Limit
  (`provider.kubernetes.qps` und `burst`), das Requests bei vielen gleichzeitigen Starts sekundenlang zurückhalten
  kann. Die Leader-Election hat
  einen eigenen API-Client mit eigenem Rate-Limit, damit solche Starts die Erneuerung der Lease nicht verzögern.
  Ein Leader, der nach einem Einfrieren aufwacht, lässt die Engines in Ruhe; ein `ATTACH`, das ihn bis zu seinem
  Neustart noch erreicht, leitet er an den neuen Leader weiter, der die Engine starten darf. Nur wenn das binnen
  `ha.handoverTimeout` nicht gelingt, scheitert es (bei einem `ATTACH`, das schon auf die Engine wartete, mit
  `… this gateway is handing over to another gateway or shutting down …`, sonst mit `quackmux: gateway is not
  ready: …; no gateway served within ha.handoverTimeout` oder `…; relaying the request to the gateway that
  serves failed (…)`) und kann wiederholt werden.
* Direkt vor dem Anlegen des Pods fragt das Gateway außerdem die Kubernetes-API, ob es schon einen Pod des
  Schlüssels gibt, auch einen, den es nicht kennt: etwa einen, dessen Token-Secret beim Start des Gateways nicht
  lesbar war (das Gateway übernimmt ihn, sobald es das Token lesen kann), oder einen eines anderen
  Gateway-Prozesses. Dann startet es keine Engine, und der Client bekommt
  `… the previous engine of this key still holds its data volume (engine pod … exists …)`.
* `ReadWriteOncePod` sichert zusätzlich ab: Der Scheduler plant keinen zweiten Pod mit demselben Claim ein,
  solange der erste läuft oder herunterfährt (in kind geprüft). `ReadWriteOnce` erlaubt dagegen mehrere Pods auf
  demselben Node; dann schützen nur das Gateway und die Dateisperre von DuckDB („Could not set lock on file“).
* Grenzen:
  * Ein erzwungenes Löschen (`kubectl delete pod --force --grace-period=0`) entfernt den Pod aus der API, bevor
    sein Container beendet ist; weder das Gateway noch der Scheduler sehen ihn danach.
  * Fällt ein Node aus, bleibt der Pod `Terminating`, bis der Node zurückkommt, der Pod erzwungen gelöscht oder
    der Node mit dem Taint `node.kubernetes.io/out-of-service` markiert wird; so lange bekommt der Schlüssel keine
    Engine. Mit lokalem Storage (etwa local-path) liegen die Daten ohnehin auf diesem Node.
  * Mit HA bleibt die Zeit, die die API für einen schon gesendeten Request braucht: Friert der Leader genau dann
    ein, entsteht sein Pod trotzdem. Ein anderer Leader übernimmt frühestens `ha.leaseDuration` nach der letzten
    Erneuerung, frisch ist die Lease nur `ha.renewDeadline` lang. Erst wenn die API für den Request länger braucht
    als die Differenz (mit den Defaults 5 s), sieht der neue Leader den Pod bei seiner Prüfung nicht; dann
    schützen ReadWriteOncePod und die Dateisperre von DuckDB.
  * Ein eigener Scheduler (`podTemplate.spec.schedulerName`) prüft ReadWriteOncePod womöglich nicht (im
    kube-scheduler tut es das Plugin `VolumeRestrictions`); dann schützen nur das Gateway und die Dateisperre.
* Wird `persistence` für ein bestehendes Profil eingeschaltet, nehmen dessen laufende Engines (ohne Volume) keine
  neuen Sessions mehr an und gehen auf DRAINING, auch mit `engine.replaceOnSpecChange: false`; die nächste
  Session eines Schlüssels bekommt sofort eine Engine mit Volume. Die alten Engines enden mit ihrer letzten
  Session (spätestens nach `engine.drainTimeout`); ihre Daten lagen nur im Speicher. Daten aus einem PVC im
  `podTemplate` übernehmen: siehe [Umstieg](#umstieg-von-einem-pvc-im-podtemplate).

**Lebenszyklus der Volumes.** Die Claims haben keine Owner-Reference. Sie bleiben, wenn die Engine endet, das
Profil entfernt oder das Gateway neu ausgerollt wird. Das Gateway löscht sie nie von sich aus.

* Name: `quackmux-data-<level>-<owner>-<subdomain>-<profil>-<hash>`, gekürzt auf ein DNS-Label (63 Zeichen); der
  Hash über `provider.kubernetes.instance` und den vollständigen Schlüssel macht ihn eindeutig. Er hängt von nichts
  anderem ab. Ein umbenanntes Profil, eine andere Subdomain oder Instanz und ein anderer Namespace der Engines
  ergeben ein neues, leeres Volume.
* Labels: `app.kubernetes.io/managed-by=quackmux`, `app.kubernetes.io/component=engine-data`,
  `quackmux.io/instance`, `quackmux.io/key-hash` (wie am Pod), `quackmux.io/share-level`, `quackmux.io/profile`.
  Annotationen: `quackmux.io/key` (der Schlüssel), `quackmux.io/user` (wessen Session ihn angelegt hat),
  `quackmux.io/last-launch` (letzter Start einer Engine damit).
* Einen Claim mit dem richtigen Namen, aber fremden Labels oder anderem `quackmux.io/key` mountet das Gateway nie;
  der Start scheitert mit `refusing to mount a claim that does not belong to the engine key`.
* `GET /api/v1/volumes[?owner=…]` listet die Volumes mit Größe, Zustand, letztem Start und der Engine, die sie
  gerade nutzt. `DELETE /api/v1/volumes/{name}` löscht eines, solange keine Engine des Schlüssels existiert und
  kein anderer laufender Pod den Claim mountet (sonst 409; vorher `DELETE /api/v1/engines/{id}`). Das prüft das
  Gateway in der Kubernetes-API, also auch für Pods, die es nicht kennt (etwa einen Debug-Pod). Nur der Leader
  listet und löscht, und erst wenn er alle Engines kennt (sonst 503). Mit `reclaimPolicy: Delete` der StorageClass
  sind die Daten danach weg.
* `kubectl delete pvc` prüft dagegen nichts: Nutzt ein Pod den Claim, löscht Kubernetes ihn, sobald der Pod endet
  (Finalizer `kubernetes.io/pvc-protection`), samt allem, was die Engine bis dahin geschrieben hat. Besser die
  Admin-API.
* `size`, `storageClassName`, `accessMode`, `labels` und `annotations` gelten nur für neue Claims; bestehende
  behalten ihre Werte. Vergrößern: `kubectl patch pvc …` mit einer StorageClass, die `allowVolumeExpansion` erlaubt.
  Bleibt ein Claim wegen seiner StorageClass oder seines Access-Modes `Pending`, hilft ein korrigiertes Profil
  allein nicht: Engine beenden (`DELETE /api/v1/engines/{id}`), den Claim löschen (`DELETE /api/v1/volumes/{name}`;
  ein nie gebundener Claim enthält keine Daten) und neu attachen. Startet eine Engine mit einem Claim, dessen
  Access-Mode oder (ausdrücklich gesetzte) StorageClass vom Profil abweicht, warnt das Gateway-Log.
* Ohne Authentifizierung (`auth.mode: none`) wählt jeder Client seinen Benutzernamen selbst: Er kann das Volume
  jedes Benutzers öffnen und mit erfundenen Namen beliebig viele anlegen. Persistente Profile gehören hinter
  `auth.mode: static` oder `jwt`; das Dev-Overlay verzichtet darauf nur zum Testen.
* Plattenplatz begrenzen: Eine ResourceQuota im Namespace (`count/persistentvolumeclaims`, `requests.storage`)
  deckelt alle Volumes. Scheitert das Anlegen an ihr, meldet der Client `… exceeded quota …`.
* Bei einer Datei-Datenbank lagert DuckDB Zwischenergebnisse neben der Datei aus (`engine.duckdb.tmp`, also auf dem
  Volume). Mit `settings.temp_directory: /tmp/duckdb-spill` (wie im Profil `persistent` von `overlays/dev`) landen
  sie im `emptyDir` des Pods, unter denselben Grenzen wie bei `:memory:`
  ([Plattenplatz für Auslagerungen](#plattenplatz-für-auslagerungen)).
* Beim Beenden macht der Entrypoint einen `FORCE CHECKPOINT`, höchstens `QUACKMUX_STOP_TIMEOUT` lang (Grace Period
  minus 5 s). Große Datenbanken brauchen eine längere `provider.kubernetes.deleteGracePeriod`; sonst spielt die
  nächste Engine das WAL beim Start ein, was gegen `startupTimeout` zählt. Das Bereitstellen eines neuen Volumes
  (Cloud-Disks: oft 10–60 s) zählt ebenfalls dagegen.
* Backups: Volume-Snapshots der StorageClass oder Werkzeuge wie Velero über die Labels; deren Annotationen setzt
  `persistence.annotations`.

**Achtung beim Deinstallieren:** Die Claims liegen im Namespace der Engines und gehen mit ihm.
`kubectl delete -k deploy/kubernetes/overlays/…` löscht den Namespace `quackmux` (base, dev und ha legen ihn an)
und damit alle Claims; mit `reclaimPolicy: Delete` der StorageClass (der Default bei kind und den meisten Clouds)
sind die Daten weg. Für persistente Profile:

* eine StorageClass mit `reclaimPolicy: Retain` verwenden (das PersistentVolume bleibt dann auch nach dem Löschen
  des Claims, die Daten lassen sich von Hand retten) und Backups einrichten (siehe oben);
* zum Deinstallieren nur das Gateway entfernen und den Namespace mit den Claims stehen lassen:

  ```sh
  kubectl -n quackmux delete deployment quackmux
  kubectl -n quackmux delete pod -l app.kubernetes.io/component=engine
  kubectl -n quackmux delete -l app.kubernetes.io/part-of=quackmux \
    service,serviceaccount,role,rolebinding,networkpolicy,poddisruptionbudget,configmap,secret
  ```

  Ein späteres `kubectl apply -k` findet die Claims über ihre Namen wieder. Alternativ ein eigenes Overlay ohne
  `namespace.yaml`, dessen Engines in einem Namespace laufen, den die Kustomization nicht verwaltet.

#### Umstieg von einem PVC im `podTemplate`

Frühere Versionen dieser Anleitung empfahlen für eine einzige schreibbare Datei ein eigenes PVC im `podTemplate`
eines `SERVER`-Profils mit genau einer Engine. Mit `persistence` bekommt der Schlüssel ein neues, leeres Volume. Die
alte Datei übernehmen, während keine Clients arbeiten:

1. Im Profil das Volume und seinen Mount aus dem `podTemplate` entfernen, `allowedShareLevels: [SERVER]`,
   `allowedSubdomains: [default]` und `persistence` ergänzen, `database` weglassen (dann `/data/engine.duckdb`) und
   ausrollen.
2. Einmal attachen: Das Gateway legt den Claim an; `GET /api/v1/volumes` zeigt seinen Namen. Detachen und alle
   Engines des Profils beenden (`GET /api/v1/engines`, `DELETE /api/v1/engines/{id}`), auch die alte mit dem
   alten PVC.
3. Einen Hilfs-Pod starten, der das alte PVC und den neuen Claim mountet (etwa unter `/alt` und `/neu`; Pod
   Security `restricted` verlangt einen gehärteten Security-Context), und kopieren:
   `cp /alt/<datei>.duckdb /neu/engine.duckdb`, eine `<datei>.duckdb.wal` daneben als `/neu/engine.duckdb.wal`.
   Der Hilfs-Pod läuft dabei als Benutzer und Gruppe 1000 wie die Engine (`runAsUser: 1000`, `runAsGroup: 1000`);
   sonst gehören die Kopien einem anderen Benutzer, und die Engine kann sie nicht schreiben (dann
   `chown 1000:1000 /neu/engine.duckdb*`).
4. Den Hilfs-Pod löschen, dann attachen. Solange er den Claim mountet, plant der Scheduler mit `ReadWriteOncePod`
   keine Engine des Schlüssels ein; mit `ReadWriteOnce` könnte eine starten, deshalb bis hierher keine Clients.

### Gemeinsame Daten read-only anhängen

Ein PVC im `podTemplate` ist **kein** Speicher pro Benutzer: Das Gateway rendert das Template für jede Engine des
Profils gleich, alle Engines des Profils mounten also dasselbe Volume (jeder Benutzer, jede Subdomain, Pool- und
Ersatz-Engines). Eine DuckDB-Datei darauf kann nur eine davon schreibend öffnen; jede weitere scheitert beim Start
(`Could not set lock on file`), auf Netzwerk-Dateisystemen ohne verlässliche Locks droht Datenverlust. Das taugt
also nur für Daten, die gelesen werden: PVC (`ReadOnlyMany`) im Template und im `initSQL`
`ATTACH '/data/lake.duckdb' AS lake (READ_ONLY)`. Das verträgt beliebig viele Engines.

### Schreibbare Daten in einem externen Katalog

Etwa DuckLake mit Postgres-Katalog und Objektspeicher (Beispiel in
[images/engine/README.md](../../images/engine/README.md)). Mehrere Engines können so dieselben Tabellen schreiben.

Eine einzige schreibbare Datei für alle: ein Profil mit `allowedShareLevels: [SERVER]`,
`allowedSubdomains: [default]` und `persistence` (Umstieg von einem PVC im `podTemplate`: siehe
[oben](#umstieg-von-einem-pvc-im-podtemplate)).

## Plattenplatz für Auslagerungen

Reicht `memory_limit` nicht, lagert DuckDB Zwischenergebnisse in sein Temp-Verzeichnis aus: bei `:memory:` nach
`/tmp/.tmp`, bei einer Datenbankdatei daneben (`<datei>.tmp`). `/tmp` ist ein `emptyDir` auf der Platte des
Nodes, das das Gateway jedem Engine-Pod mitgibt. Ohne Grenze belegt DuckDB bis zu 90 % des freien Platzes; eine
einzige Query kann so den Node füllen. Die mitgelieferten Profile setzen deshalb zwei Grenzen:

| Profil | `memory_limit` / `limits.memory` | `settings.max_temp_directory_size` | `ephemeral-storage` Request / Limit |
|---|---|---|---|
| `xs` (base, ha) | 1.5GB / 2Gi | 4GiB | 1Gi / 6Gi |
| `s`, `default` (base, ha) | 3GB / 4Gi | 8GiB | 1Gi / 10Gi |
| `m` (base, ha) | 6GB / 8Gi | 16GiB | 1Gi / 18Gi |
| `l`, `large` (base, ha) | 12GB / 16Gi | 32GiB | 1Gi / 34Gi |
| `xl` (base, ha) | 24GB / 32Gi | 64GiB | 1Gi / 66Gi |
| `default`, `persistent`, `sized` (dev) | 700MB bzw. 600MB / 1Gi | 2GiB | 256Mi / 4Gi |

* **`settings.max_temp_directory_size`**, das Doppelte von `limits.memory`: Braucht eine Query mehr, scheitert nur
  sie (`Out of Memory Error: failed to offload data block … This limit was set by the 'max_temp_directory_size'
  setting.`), Session und Engine bleiben.
* **`resources.limits.ephemeral-storage`**, 2 GiB darüber für das Container-Log und andere Dateien in `/tmp`: Das
  `emptyDir` hat kein `sizeLimit`, zählt aber zum ephemeren Speicher des Pods. Belegt der Pod mehr, räumt das
  Kubelet die Engine (Event `Evicted`: `Pod ephemeral local storage usage exceeds the total limit of containers …`),
  und alle ihre Sessions enden ([Fehlersuche](#fehlersuche)). Das Limit des Pods ist die Summe der Container-Limits;
  Sidecars aus dem `podTemplate` mit eigenem Limit erhöhen es.
* **`resources.requests.ephemeral-storage`** bleibt klein: Ohne Auslagern braucht eine Engine kaum Platte, und der
  kleine Request hält die Profile auch auf Nodes mit wenig Platte planbar. Der Scheduler reserviert aber nur den
  Request: Lagern mehrere
  Engines eines Nodes gleichzeitig aus, kann seine Platte volllaufen, und das Kubelet räumt zuerst die Pods, die
  mehr als ihren Request belegen (kind schaltet diese Schwelle ab). Wer das ausschließen will, setzt den Request
  auf das Limit und braucht Nodes mit so viel freier Platte.
* **Eigene Werte:** `max_temp_directory_size` unter `limits.ephemeral-storage` halten (`GiB` bei DuckDB und `Gi`
  bei Kubernetes sind dieselbe Einheit, `GB` bei DuckDB ist kleiner). Die Nodes brauchen den Platz wirklich: Hat
  ein Node weniger frei als `max_temp_directory_size`, läuft er voll, bevor eine der Grenzen greift.
* **Persistente Profile:** Mit einer Datenbankdatei lagert DuckDB auf dem Volume aus und belegt dort den Platz der
  Daten. Das Profil `persistent` von `overlays/dev` setzt deshalb `settings.temp_directory: /tmp/duckdb-spill`;
  dann gelten dieselben Grenzen wie bei `:memory:`. Wer doch auf dem Volume auslagert, hält
  `max_temp_directory_size` unter dessen freiem Platz, der mit den Daten schrumpft.
* **Geteilte Engines:** Ohne `lock_configuration` kann jede Session die Grenze von DuckDB per `SET GLOBAL
  max_temp_directory_size` verschieben; dann bleibt nur das Limit des Kubelets, und es trifft alle Sessions der
  Engine. Eine gehärtete Engine sperrt das ([Gehärtete geteilte Engines](#gehärtete-geteilte-engines)).

## Kataloge, die Sessions anhängen (`resetOnIdle`)

Ein `ATTACH` gilt in DuckDB für die ganze Engine, nicht für eine Verbindung. USER-, GROUP- und SERVER-Engines laufen
über das Ende einer Session hinaus; was eine Session anhängt, sehen alle späteren und parallelen Sessions derselben
Engine. Beim Quack-`ATTACH` übernimmt der Client die Tabellendefinitionen aller Datenbanken der Engine.

### Fehlerbild: lazy angehängte Iceberg-Kataloge

Hängt eine Session einen Iceberg-Katalog (etwa AWS Glue) mit dem Default `TABLE_RESOLUTION 'lazy'` an, listet DuckDB
dessen Tabellen mit einer Platzhalterspalte vom Typ `UNKNOWN`. Ab dann scheitert jedes weitere Quack-`ATTACH` auf
diese Engine:

```
Binder Error: Failed to bind remote table ...
while attaching quack catalog "lake": Catalog Error: Type with name UNKNOWN does not exist!
```

DuckDB dokumentiert das ([Troubleshooting Quack](https://duckdb.org/docs/2.0/quack/troubleshooting#attach-fails-to-bind-a-remote-table-definition),
[Iceberg-Optionen](https://duckdb.org/docs/2.0/core_extensions/iceberg/iceberg_options#attach-options)). Betroffen
sind **(a)** eine zweite Verbindung desselben Benutzers, solange die erste offen ist, **(b)** ein neues `ATTACH`
nach dem Ende der Session, solange die Engine noch läuft (bis `engine.idleTimeout`), und **(c)** eine Engine, die
sich über den Ingress mit ihrem eigenen Gateway verbindet; das lehnt das Gateway inzwischen ab
([Schleifenschutz](#engines-die-ein-gateway-anhängen-schleifenschutz)). Betroffen ist auch **(d)** die Session, die
den Katalog angehängt hat, sobald ihr Client den Katalog neu lädt, etwa nach `CREATE TABLE lake.…`; das trifft auch
CONNECTION-Engines. Und **(e)** Tabellen, die DuckDB nicht laden kann (fremde oder Nicht-Iceberg-Tabellen, fehlende
Rechte), behalten den Platzhalter auch unter `TABLE_RESOLUTION 'eager'`.

| Option | Deckt ab | Kosten und Grenzen |
|---|---|---|
| **G. `catalogViews: true` im Profil** (unten, empfohlen) | (a), (b), (d), (e), auch ein lazy `ATTACH` zur Laufzeit | lazy bleibt schnell, kein zusätzlicher Pod, keine zusätzlichen Rechte. Ungelöste Tabellen erscheinen im Client als Views ohne Spalten, bis eine Abfrage sie auf der Engine aufgelöst hat und der Client neu anhängt; ein Upload lokaler Zeilen in eine solche View scheitert. Hängt am Text der Katalogabfrage von DuckDB 2.0.0 und 2.0.1; eine neue Client-Version, die anders fragt, meldet das Gateway. |
| **A. eager im Profil:** `ATTACH … (TYPE iceberg, …, TABLE_RESOLUTION 'eager')` im `initSQL` | (a), (b) | Das `ATTACH` beim Start holt nur die Konfiguration des Katalogs; die Metadaten aller Tabellen lädt DuckDB beim ersten Auflisten, meist beim ersten Quack-`ATTACH` eines Clients, das entsprechend dauert. Jedes Quack-`ATTACH` überträgt die Spalten aller Tabellen. Lässt sich eine Tabelle nicht laden (fremde oder Nicht-Iceberg-Tabellen, etwa in Glue), bekommt sie trotzdem den Platzhalter `UNKNOWN`, und jedes Quack-`ATTACH` scheitert wieder: [Kataloge pro Profil einschränken](#kataloge-pro-profil-einschränken). Ein lazy `ATTACH` einer Session zur Laufzeit macht es ebenfalls kaputt. |
| **B. `resetOnIdle: true` im Profil** (unten) | (b) | lazy bleibt schnell. Parallele Sessions (a) deckt es nicht ab. |
| **C. CONNECTION-Engines:** `allowedShareLevels: [CONNECTION]` im Profil (Token `share_level=connection`) | (a), (b) | Jede Session startet eine Engine (ein Warm-Pool verbirgt das, `warmPool`), kein geteilter Zustand, mehr Pods, `maxEnginesPerUser` ist schneller erreicht. |
| **D. lazy `ATTACH` ablehnen** | verhindert das Fehlerbild | Nicht eingebaut: Das Gateway müsste den SQL-Text prüfen, ein Hinweis für Benutzer, keine Grenze. Gehärtete Engines lehnen jedes `ATTACH` einer Session ohnehin ab ([Gehärtete geteilte Engines](#gehärtete-geteilte-engines)). |

G löst das Fehlerbild, ohne dass jemand eager braucht, und lässt sich mit B kombinieren: B räumt Kataloge weg, die
niemand mehr nutzt, und hält so jedes Quack-`ATTACH` kurz, denn der Client lässt bei jedem `ATTACH` alle Kataloge der
Engine auflisten. A, C und D braucht es mit G nicht. Die Analyse mit Messungen steht in
[docs/iceberg-lazy-catalogs.md](../../docs/iceberg-lazy-catalogs.md).

### Ungelöste Tabellen als Views (`catalogViews`)

```yaml
profiles:
  lakehouse:
    extends: m
    description: "Lakehouse-Arbeit: Iceberg-Kataloge lazy, ungelöste Tabellen als Views"
    catalogViews: true
    resetOnIdle: true
    initSQL: |
      -- lazy genügt: Der Katalog ist sofort da, ohne Ladezeit beim Start.
      ATTACH '111122223333' AS lakehouse (TYPE iceberg, ENDPOINT_TYPE glue, SECRET glue);
```

* **Wirkung:** Der Quack-Client lädt beim `ATTACH` die Definitionen aller Tabellen der Engine und bindet sie lokal;
  an der Platzhalterspalte `UNKNOWN` scheitert er. Views bindet er dagegen nicht: Er legt sie als
  `quack_query_by_name(…)` an und fragt sie erst bei Gebrauch auf der Engine ab. Mit `catalogViews` erkennt die
  Autorisierungsfunktion der Engine die Abfrage, mit der der Client die Tabellen lädt, und liefert ihm Tabellen mit
  Platzhalter als Views gleichen Namens. Fragt jemand eine solche View ab, lädt DuckDB auf der Engine die Tabelle,
  wie unter lazy üblich. Filter, Projektionen und Aggregate gehen weiterhin ganz zur Engine. Aufgelöste Tabellen
  bleiben Tabellen, alle anderen Abfragen bleiben unverändert.
* **Was das Gateway tut:** Es setzt vor das `initSQL` des Profils die Makros `quackmux_catalog_views` und die
  Autorisierungsfunktionen mit Views (`quackmux_authorize_views`, `quackmux_authorize_views_hardened`,
  `quackmux_authorize_listing_views`; Quelle: [internal/engine/catalogviews.sql](../../internal/engine/catalogviews.sql)).
  Nach dem `initSQL` wählt es per `SET GLOBAL quack_authorization_function` die Variante, die zur bisherigen Funktion
  passt: ohne Funktion (`quack_nop_authorization`) die einfache, nach `.read …/authorize.sql` die gehärtete, nach dem
  Umschalten auf `quackmux_authorize_listing` deren Variante. Die Prüfung der gehärteten Engine läuft unverändert
  zuerst; umgeschrieben wird nur, was sie zulässt. Ein Engine-Image braucht es dafür nicht, und es kostet etwa
  0,2 ms pro Query.
* **Einschalten:** `catalogViews: true` im Profil oder in `profileDefaults`. Das ändert das `initSQL` und damit die
  Pod-Spezifikation: Mit `engine.replaceOnSpecChange` ersetzt das Gateway laufende Engines wie bei jeder Änderung
  des `initSQL`, sonst gilt es für neue Engines. Die Zählung der Katalogabfragen (`quackmux_catalog_queries_total`,
  unten) folgt dagegen der Konfiguration des Gateways, nicht der Engine: Sessions auf Engines, die vor dem
  Einschalten gestartet sind (`"specCurrent": false` in `GET /api/v1/engines`), und auf statischen Engines zählen
  unter `kind="tables"`, auch wenn ihre Engine nichts umschreibt. Nach dem Ausschalten zählt das Gateway nichts
  mehr, auch auf Engines, die noch umschreiben.
* **Provider:** `kubernetes` und `process`. Statische Engines starten nicht durch das Gateway (die Validierung
  warnt); dort gehört der Inhalt von `catalogviews.sql` an den Anfang des Init-SQL der Engine und nach dem Init-SQL
  `SET GLOBAL quack_authorization_function = 'quackmux_authorize_views'` (gehärtet: `…_views_hardened` bzw.
  `quackmux_authorize_listing_views`).

Grenzen:

* **Spalten im Client:** Views zeigen im Client keine Spalten in `information_schema.columns` und `duckdb_columns()`,
  auch nicht nach einer Abfrage in derselben Session; SQL-Editoren zeigen sie ohne Spalten. `DESCRIBE lake.…`
  funktioniert. Wurde eine Tabelle auf der Engine einmal abgefragt, kommt sie beim nächsten Quack-`ATTACH` als
  Tabelle mit Spalten an.
* **Uploads:** `INSERT INTO lake.… SELECT … FROM <lokale Tabelle>` in eine noch ungelöste Tabelle scheitert mit
  `… is not an table`. `INSERT … VALUES` und alles, was als Ganzes zur Engine geht (`CONNECT`, `lake.query(…)`),
  funktionieren. Abhilfe: die Tabelle einmal abfragen und neu anhängen.
* **Nicht ladbare Tabellen** erscheinen ebenfalls als Views; erst ihre Abfrage liefert den Fehler von Iceberg.
* **Client-Versionen:** Erkannt wird der Text, mit dem DuckDB 2.0.0 und 2.0.1 die Tabellen laden. Fragt eine spätere
  Version anders, schreibt die Engine nichts um: Ihr `ATTACH` scheitert wieder wie ohne `catalogViews`. Das Gateway
  zählt die Katalogabfragen der Clients auf solchen Profilen (`quackmux_catalog_queries_total{profile,kind,
  client_version}`) und loggt die erste unbekannte je Client-Version als Warnung (`catalogViews does not recognize
  the catalog query of this client version`). `kind="unknown"` größer 0 ist der Anlass, quackmux zu aktualisieren.
  Sessions, die ein Gateway nach einem Neustart oder einer HA-Übergabe übernommen hat, zählen unter
  `client_version="adopted"`: Ihre Version kennt das Gateway nicht, weil sie nur in der Verbindungsanfrage steht.
  Für sie alle zusammen loggt es die erste unbekannte Abfrage einmal (`clientVersion=adopted`, mit `user` und
  `session`).
* **Eigene Autorisierungsfunktion:** `catalogViews` erweitert nur die des Images. Setzt das `initSQL` oder
  `settings` (`quack_authorization_function`) eine andere, startet die Engine nicht (`catalogViews: the init SQL
  sets quack_authorization_function = '…'`), ebenso wenn `settings` oder `initSQL` die Konfiguration sperren
  (`lock_configuration` gehört ins `postStartSQL`). Die Validierung warnt in diesen Fällen, und auch, wenn das
  `postStartSQL` die Autorisierungsfunktion setzt: Sie ersetzte die mit Views.
* **SQL aus Dateien:** Die Variablen `QUACKMUX_INIT_SQL_FILE` und `QUACKMUX_POST_START_SQL_FILE` des Engine-Images
  lassen sich über `env` des Profils (oder des Containers `engine` im `podTemplate`) setzen. Ihr SQL läuft nach dem
  `initSQL` des Gateways, also nach der Wahl der Autorisierungsfunktion. Setzt es die Funktion oder liest es
  `authorize.sql`, ersetzt es die Variante mit Views ohne Fehler, und Quack-`ATTACH`s scheitern wieder an
  ungelösten Tabellen. Den Inhalt der Dateien sieht `quackmux validate` nicht; es warnt deshalb bei jedem Profil
  mit `catalogViews`, das eine der beiden Variablen setzt. Abhilfe: das SQL ins `initSQL` bzw. `postStartSQL`
  übernehmen (das `.read` von `authorize.sql` und die Wahl der Funktion gehören mit `catalogViews` ins `initSQL`),
  oder die Dateien prüfen und die Warnung hinnehmen.
* **Datenbankdatei:** Wie `authorize.sql` legt `catalogViews` seine Makros in der Default-Datenbank an, mit
  `persistence` also in der Datei; jeder Start legt sie neu an.

### Zurücksetzen im Leerlauf (`resetOnIdle`)

```yaml
profiles:
  lakehouse:
    extends: m
    description: "Lakehouse-Arbeit: Kataloge der Sessions werden im Leerlauf gelöst"
    resetOnIdle: true
    initSQL: |
      -- Was das initSQL anhängt, gehört zum Ausgangsstand und bleibt. Ein
      -- Iceberg-Katalog hier braucht catalogViews: true (Option G) oder,
      -- wenn alle seine Tabellen ladbar sind, TABLE_RESOLUTION 'eager' (Option A).
      ATTACH 's3://example-bucket/lake.duckdb' AS lake (READ_ONLY);
```

* **Ausgangsstand:** Sobald der Quack-Server der neuen Engine antwortet, listet das Gateway über eine eigene
  Verbindung mit dem Engine-Token ihre Datenbanken (`SELECT database_name FROM duckdb_databases()`) und schreibt die
  Liste in die Pod-Annotation `quackmux.io/baseline-databases`. Erst dann bekommt die Engine Sessions. Was das
  `initSQL` anhängt, steht in der Liste. Das `postStartSQL` läuft dagegen erst nach `quack_serve`; was es anhängt,
  fehlt womöglich, und ein Zurücksetzen löst es dann oder scheitert. Die Validierung warnt deshalb bei `ATTACH` oder
  `DETACH` im `postStartSQL` eines solchen Profils: Datenbanken gehören ins `initSQL`. Gehärtete Engines lehnen das
  Listing ab, bis das `postStartSQL` sie gehärtet hat. Das Gateway wiederholt ein gescheitertes Listing jede Sekunde
  bis zum Ende von `startupTimeout` (Profil oder `engine.startupTimeout`). Gelingt es bis dahin nicht, beendet es
  die Engine; wartende Clients bekommen eine Meldung mit `reset: listing the databases of the new engine failed
  (resetOnIdle): …` und dem letzten Fehler.
* **Auslöser:** Endet die letzte Session einer Engine, auf der seit dem letzten Zurücksetzen eine Session war, und
  läuft kein Request und ist keine neue Session reserviert, löst das Gateway jede Datenbank, die nicht im
  Ausgangsstand steht (`DETACH DATABASE IF EXISTS "…"`), und prüft das Ergebnis mit einem zweiten Listing. Neue
  Sessions der Engine warten so lange (höchstens eine Minute). Die Engine, ihr Speicher und ihre Datenbanken aus
  dem Ausgangsstand bleiben.
* **Fehlerfall:** Scheitert das Zurücksetzen (Engine nicht erreichbar, `DETACH` abgelehnt, eine Datenbank des
  Ausgangsstands fehlt, nach dem `DETACH` ist noch etwas übrig), beendet das Gateway die Engine: Eine neue Engine
  ist immer sauber. Wartende Sessions bekommen eine neue Engine.
* **Neustart und Übernahme:** Ein neu gestartetes Gateway (auch der neue Leader mit `overlays/ha`) liest den
  Ausgangsstand aus der Annotation; selbst listet es eine Engine, die es beim Start vorfindet, nicht. Solche
  Engines gelten als benutzt: Das Gateway setzt sie zurück, sobald sie nach `engine.recoveryGrace` ohne Session
  sind, auch wenn keine Session zurückkam. Bis dahin können Clients zurückkommen, deren Sessions es noch nicht
  kennt. Fehlt die Annotation (Engine von einem Gateway ohne `resetOnIdle` gestartet), beendet es die Engine
  stattdessen. Wer `resetOnIdle` für ein Profil einschaltet und das Gateway neu startet, verliert so die
  ungenutzten Engines des Profils etwa `engine.recoveryGrace` später.
* **Zurückkehrende Clients:** Meldet sich nach einem Gateway-Neustart ein Client, während das Gateway seine Engine
  zurücksetzt, bekommt er `engine … is being reset, try again shortly` und kann es erneut versuchen. Hat das
  Zurücksetzen Datenbanken gelöst, seit seine Session geöffnet wurde, übernimmt das Gateway die Session nicht mehr
  (`the engine was reset since the session was opened (resetOnIdle)`): Was sie angehängt hatte, kann fehlen. Der
  Client muss neu `ATTACH`en.
* **HA:** Nur der Leader setzt zurück. Ist seine Lease direkt vor dem `DETACH` nicht mehr frisch, bricht er ab und
  überlässt die Engine dem nächsten Leader, der sie als benutzt übernimmt.

Grenzen:

* **Parallele Sessions (a):** Solange eine Session der Engine offen ist, löst das Gateway nichts; der Katalog
  bleibt allen Sessions sichtbar. Dafür Option C.
* **Nur Datenbanken:** Secrets (`CREATE SECRET` einer Session), Einstellungen (`SET GLOBAL`), geladene Extensions,
  Makros und Tabellen in der Engine-Datenbank `memory` bleiben. Auf GROUP- und SERVER-Engines können also andere
  Benutzer ein Secret weiter nutzen, das eine Session angelegt hat; wer das ausschließen muss, gibt Benutzern
  eigene Engines oder härtet die Engine.
* **Nach Namen:** Das Gateway vergleicht nur Namen. Löst eine Session eine Datenbank des Ausgangsstands, scheitert
  das Zurücksetzen, und die Engine endet; hängt sie unter demselben Namen etwas anderes an, bleibt das.
* **Gehärtete Engines:** `quackmux_authorize` lässt das Listing des Gateways durch und lehnt `ATTACH` und `DETACH`
  jeder Session ab; das Zurücksetzen findet dort also nichts. Ein eigenes Makro, das Sessions `ATTACH` erlaubt,
  muss auch `DETACH DATABASE IF EXISTS "…"` erlauben, sonst endet die Engine nach jeder solchen Session.
* **Provider:** nur `kubernetes` und `process` (mit `static` lehnt die Validierung `resetOnIdle` ab, denn das Gateway
  beendet eine Engine, deren Zurücksetzen scheitert). CONNECTION-Engines und Warm-Pools betrifft es nicht.

`GET /api/v1/engines/{id}` zeigt den Ausgangsstand (`baselineDatabases`) und, während das Gateway zurücksetzt,
`"resetting": true`; die Metrik `quackmux_engine_resets_total{profile,result}` zählt die Ergebnisse
([Metriken](#metriken)).

## Kataloge pro Profil einschränken

Ein geteilter Iceberg-Katalog wie AWS Glue enthält oft Namespaces anderer Werkzeuge im selben Konto, etwa die
CUR-Tabellen für Athena. DuckDB zählt den ganzen Katalog auf, sobald ihn jemand auflistet: beim Quack-`ATTACH` eines
Clients, bei `information_schema`, `duckdb_tables()` und `duckdb_columns()` und im Navigator eines SQL-Editors.
Filtern können das weder DuckDB noch das Gateway. Die Iceberg-Extension kennt beim `ATTACH` keine Auswahl von
Namespaces (eine Option `NAMESPACES` lehnt sie mit `Unhandled options found: namespaces` ab), `DEFAULT_SCHEMA` legt
nur den Default fest, und `DETACH` löst nur den ganzen Katalog. Das Gateway reicht die Nachrichten byte-genau durch
([oben](#fehlerbild-lazy-angehängte-iceberg-kataloge)). Die Einschränkung gehört in den Katalog: Er listet, was die
aufrufende Identität sehen darf, und mit `serviceAccountName` bekommt jedes Profil eine eigene Identität.

### Was fremde Tabellen auslösen

Gemessen mit DuckDB 2.0.0 (Iceberg-Extension `4c0c087`) gegen einen Test-Katalog mit Iceberg-REST-API, der Katalog
im `initSQL` mit `TABLE_RESOLUTION 'eager'`:

* **Engine-Start:** Das `ATTACH` holt nur die Konfiguration des Katalogs; die Engine startet, ohne Tabellen zu
  laden. Die Metadaten jeder Tabelle lädt DuckDB beim ersten Auflisten, meist beim ersten Quack-`ATTACH` eines
  Clients, das entsprechend dauert. Jedes weitere Auflisten fragt die Namespaces und die Tabellenlisten erneut ab
  (eine Anfrage pro Namespace), die Metadaten der Tabellen nicht.
* **Tabellen, deren Metadaten sich nicht laden lassen:** Glue liefert für Nicht-Iceberg-Tabellen wie CUR 404
  (`NoSuchIcebergTableException`), ohne Recht 403 (laut AWS-Dokumentation; im Test nachgestellt). Das Auflisten scheitert daran nicht: DuckDB listet die Tabelle
  mit der Platzhalterspalte `__` vom Typ `UNKNOWN`. Jedes Quack-`ATTACH` auf die Engine scheitert dann:

  ```
  Binder Error: Failed to bind remote table lake.cur.cur_report while attaching quack catalog "remote": Catalog Error: Type with name UNKNOWN does not exist!
  …
  SQL: CREATE TABLE cur.cur_report(__ UNKNOWN);
  ```

  Der Hinweis in der Meldung empfiehlt `TABLE_RESOLUTION 'eager'`; der Katalog ist aber schon eager.
* **403 auf die Tabellenliste eines Namespaces:** Der Namespace erscheint leer. **403 auf die Liste der
  Namespaces:** Der ganze Katalog erscheint leer, auch die eigenen Namespaces. Beides ohne Fehler; voll
  qualifizierte Namen (`lake.analytics.orders`) schlägt DuckDB trotzdem nach.
* **Warnungen:** DuckDB warnt in allen drei Fällen, etwa `Could not resolve the columns of Iceberg table
  'cur.cur_report' while listing: GetTableInformation endpoint returned response code NotFound_404 …` oder
  `GET …/v1/namespaces returned Forbidden_403`. Im Log der Engine erscheint das nicht, nur in einer interaktiven
  DuckDB-CLI. Prüfen lässt es sich mit SQL ([unten](#prüfen-vor-dem-rollout)).

Die Identität eines Profils muss also die Namespaces auflisten dürfen und darin nur Iceberg-Tabellen sehen, die sie
laden darf. Ob der Katalog fremde Namespaces aus der Liste filtert oder ihre Tabellen mit 403 ablehnt, ist für
DuckDB gleich; stören nur gelistete Tabellen, die sich nicht laden lassen.

### Das Muster

1. **Ein ServiceAccount pro Profil,** gebunden an eine Cloud-Rolle, die nur die Namespaces des Profils lesen darf.
   Kein geteilter Account mit breiten Rechten: Jeder SQL-Benutzer der Engine kann die Rechte der Rolle nutzen, nicht
   nur über den Katalog (ein eigenes `CREATE SECRET` mit `credential_chain`, `read_parquet('s3://…')`). In einer
   ungehärteten Engine liest er mit `read_text()` auch die Token-Datei von IRSA und nutzt die Rolle damit außerhalb
   der Engine.
2. **Die Rolle muss auflisten dürfen:** die Namespaces (sonst ist der Katalog leer) und die Tabellen der eigenen
   Namespaces. Jede gelistete Tabelle muss sie auch laden dürfen. Fremde Namespaces dürfen fehlen oder leer sein.
3. **Den Katalog im `initSQL` anhängen,** mit `TABLE_RESOLUTION 'eager'` (Option A
   [oben](#fehlerbild-lazy-angehängte-iceberg-kataloge)). `quackmux validate` warnt bei einem Iceberg-`ATTACH` ohne
   eager.
4. **Ein Engine-Image mit den Extensions** `iceberg`, `avro` und `aws`. Das Default-Image enthält nur `quack` und
   `httpfs`, und Engines installieren nichts nach:
   `docker build --build-arg DUCKDB_EXTENSIONS="quack httpfs iceberg avro aws" …`
   ([Weitere Extensions](../../images/engine/README.md#weitere-extensions)).

### Beispiel: AWS Glue auf EKS

ServiceAccount im Namespace der Engines, mit IRSA:

```yaml
apiVersion: v1
kind: ServiceAccount
metadata:
  name: duckdb-engine-analytics
  namespace: quackmux
  annotations:
    eks.amazonaws.com/role-arn: arn:aws:iam::111122223333:role/duckdb-engine-analytics
automountServiceAccountToken: false
```

Mit EKS Pod Identity entfällt die Annotation, stattdessen:

```sh
aws eks create-pod-identity-association --cluster-name <cluster> --namespace quackmux \
  --service-account duckdb-engine-analytics --role-arn arn:aws:iam::111122223333:role/duckdb-engine-analytics
```

Ein Token der Kubernetes-API bekommen Engines nicht; das Token für AWS hängt der EKS-Webhook als eigenes Volume ein.
Das Profil:

```yaml
profiles:
  lake-analytics:
    extends: m
    description: "Glue-Namespace analytics, nur lesen"
    image: registry.example.com/duckdb-engine:2.0.0-iceberg
    serviceAccountName: duckdb-engine-analytics
    env:
      - {name: AWS_REGION, value: eu-central-1}
      # Lieber scheitern als die Rolle des Nodes nutzen.
      - {name: AWS_EC2_METADATA_DISABLED, value: "true"}
    initSQL: |
      LOAD httpfs; LOAD aws; LOAD avro; LOAD iceberg;
      -- IRSA. Mit EKS Pod Identity: CHAIN 'container', REFRESH auto
      CREATE SECRET glue (TYPE s3, PROVIDER credential_chain, CHAIN 'web_identity',
          REGION 'eu-central-1');
      ATTACH '111122223333' AS lake (TYPE iceberg, ENDPOINT_TYPE 'glue', SECRET glue,
          TABLE_RESOLUTION 'eager', READ_ONLY);
```

* **`CHAIN 'web_identity'`** liest `AWS_ROLE_ARN` und `AWS_WEB_IDENTITY_TOKEN_FILE`, die der EKS-Webhook setzt, und
  erneuert die Credentials selbst. Eine ausdrückliche Kette scheitert, wenn Annotation oder Zuordnung fehlen, statt
  auf die Rolle des Nodes (Metadaten-Dienst) auszuweichen; `AWS_EC2_METADATA_DISABLED` sperrt diesen Weg zusätzlich.
  Ohne `CHAIN` probiert DuckDB die ganze Kette des AWS-SDK durch und erneuert nur mit `REFRESH auto`.
* **`CREATE SECRET` holt die Credentials sofort.** Erreicht die Engine STS nicht (IRSA:
  `sts.<region>.amazonaws.com:443`, dafür braucht der Pod `AWS_REGION`) oder den Pod-Identity-Agent
  (`169.254.170.23:80`), scheitert ihr Start ([Fehlersuche](#fehlersuche)).
* **`ENDPOINT_TYPE 'glue'`** nimmt Region und Signatur aus dem Secret. Die Engine braucht dazu
  `glue.<region>.amazonaws.com` und `s3.<region>.amazonaws.com`.

IAM-Policy der Rolle, nur für die Glue-Datenbank `analytics` (Konto, Region und Bucket anpassen):

```json
{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Sid": "GlueIcebergRestReadOneNamespace",
      "Effect": "Allow",
      "Action": ["glue:GetCatalog", "glue:GetDatabase", "glue:GetDatabases", "glue:GetTable", "glue:GetTables"],
      "Resource": [
        "arn:aws:glue:eu-central-1:111122223333:catalog",
        "arn:aws:glue:eu-central-1:111122223333:database/analytics",
        "arn:aws:glue:eu-central-1:111122223333:table/analytics/*"
      ]
    },
    {
      "Sid": "ListTablePrefix",
      "Effect": "Allow",
      "Action": "s3:ListBucket",
      "Resource": "arn:aws:s3:::example-lake-bucket",
      "Condition": {"StringLike": {"s3:prefix": ["analytics/", "analytics/*"]}}
    },
    {
      "Sid": "ReadTableMetadataAndData",
      "Effect": "Allow",
      "Action": "s3:GetObject",
      "Resource": "arn:aws:s3:::example-lake-bucket/analytics/*"
    },
    {
      "Sid": "LakeFormationCredentialVending",
      "Effect": "Allow",
      "Action": "lakeformation:GetDataAccess",
      "Resource": "*"
    }
  ]
}
```

* **Glue-Rechte:** `GetCatalog` braucht die Konfiguration, `GetDatabase(s)` die Namespaces, `GetTable(s)` die
  Tabellen. Rechte auf eine Datenbank brauchen auch das Recht auf den Katalog, Rechte auf eine Tabelle auch die auf
  Datenbank und Katalog.
* **S3:** DuckDB liest Metadaten, Manifeste und Daten mit dem Secret der Engine, solange der Katalog keine
  Credentials ausgibt. Bei SSE-KMS kommt `kms:Decrypt` auf den Schlüssel hinzu.
* **`lakeformation:GetDataAccess`** braucht nur, wer Lake Formation Credentials ausgeben lässt (DuckDB fragt
  standardmäßig danach).
* **IAM-Erlaubnisse addieren sich.** Hängt an der Rolle noch eine Policy mit breiteren Glue-Rechten (etwa
  `AWSGlueConsoleFullAccess` oder `glue:*` auf `*`), sieht sie wieder alles.

Verwaltet Lake Formation den Katalog, gehören die Rechte dorthin:

```sh
ROLE_ARN=arn:aws:iam::111122223333:role/duckdb-engine-analytics

# Namespace sichtbar (Namespaces auflisten und laden)
aws lakeformation grant-permissions \
  --principal DataLakePrincipalIdentifier=$ROLE_ARN \
  --permissions DESCRIBE \
  --resource '{"Database":{"CatalogId":"111122223333","Name":"analytics"}}'

# Alle Tabellen des Namespaces auflisten und laden. SELECT und DESCRIBE zusammen: Eine Tabelle, die die Rolle
# sieht, aber nicht laden darf, wird zum UNKNOWN-Platzhalter.
aws lakeformation grant-permissions \
  --principal DataLakePrincipalIdentifier=$ROLE_ARN \
  --permissions SELECT DESCRIBE \
  --resource '{"Table":{"CatalogId":"111122223333","DatabaseName":"analytics","TableWildcard":{}}}'

aws lakeformation list-permissions --principal DataLakePrincipalIdentifier=$ROLE_ARN
```

Credentials gibt Lake Formation nur für registrierte Orte aus (`aws lakeformation register-resource`) und nur, wenn
in den Einstellungen des Data Lake der volle Tabellenzugriff für externe Engines erlaubt ist
(`AllowFullTableExternalDataAccess`; `put-data-lake-settings` ersetzt alle Einstellungen, also vorher
`get-data-lake-settings`). **Lake Formation filtert nur, was es verwaltet:** Datenbanken, die noch die
Default-Berechtigung `IAMAllowedPrincipals` tragen, regelt allein IAM, also die Policy oben. Wer sie entfernt, ändert
den Zugriff bestehender Athena-Nutzer; das mit den Eigentümern des Katalogs abstimmen.

Beide Ausschnitte folgen der AWS-Dokumentation; gegen ein echtes Konto sind sie nicht getestet.

### Filtern oder Fehler? (Glue)

| Aufruf (Iceberg-REST) | IAM-Policy wie oben | Lake Formation | Ergebnis in DuckDB (gemessen) |
|---|---|---|---|
| Namespaces auflisten | nicht dokumentiert: gefiltert oder `AccessDenied` | gefiltert (nur verwaltete Datenbanken) | gefiltert: nur `analytics`; 403: Katalog leer |
| Tabellen eines fremden Namespaces | `AccessDenied`, denn der Datenbank-ARN fehlt | gefiltert: keine Tabellen | Namespace leer, kein Fehler |
| Tabellen von `analytics` | gefiltert auf die erlaubten Tabellen-ARNs | gefiltert | gelistet |
| Tabelle laden | erlaubt (`GetTable` plus S3) | mit `SELECT` und `DESCRIBE` | Nicht-Iceberg-Tabelle oder ohne Recht: `UNKNOWN`, Quack-`ATTACH` scheitert |

Die IAM-Spalte gilt laut AWS-Doku für die Glue-API (`GetTables`); dass der Iceberg-REST-Endpoint dieselben Regeln
anwendet, ist naheliegend, aber nicht dokumentiert. Lehnt Glue das Auflisten der Namespaces ab, braucht die Rolle
`glue:GetDatabase` und `glue:GetDatabases` auch auf `database/*` ([Prüfen](#prüfen-vor-dem-rollout)). Folgerung: IAM allein genügt, solange `analytics` nur
Iceberg-Tabellen enthält. Liegen Nicht-Iceberg-Tabellen in derselben Glue-Datenbank, nennt die Policy die
Iceberg-Tabellen einzeln (`table/analytics/orders` statt `table/analytics/*`; mit Lake Formation entsprechend Rechte
pro Tabelle), oder sie ziehen in eine eigene Datenbank.

### Beispiel: anderer REST-Katalog

Etwa Apache Polaris, Lakekeeper oder Unity Catalog, mit einem OAuth2-Client pro Profil:

```yaml
profiles:
  lake-rest:
    extends: m
    image: registry.example.com/duckdb-engine:2.0.0-iceberg
    env:
      - name: LAKE_CLIENT_SECRET
        valueFrom:
          secretKeyRef: {name: lake-analytics-oauth, key: client-secret}
    initSQL: |
      LOAD httpfs; LOAD avro; LOAD iceberg;
      CREATE SECRET lake_oauth (TYPE iceberg, CLIENT_ID 'quackmux-analytics',
          CLIENT_SECRET getenv('LAKE_CLIENT_SECRET'),
          OAUTH2_SERVER_URI 'https://catalog.example.com/api/catalog/v1/oauth/tokens',
          OAUTH2_SCOPE 'PRINCIPAL_ROLE:analytics_reader');
      ATTACH 'analytics_warehouse' AS lake (TYPE iceberg, URI 'https://catalog.example.com/api/catalog',
          SECRET lake_oauth, TABLE_RESOLUTION 'eager', READ_ONLY);
```

* **Ein Client pro Profil,** mit Leserechten nur auf dessen Namespaces. Die Rechtemodelle unterscheiden sich
  (Polaris: Principal- und Katalog-Rollen, Unity Catalog: `USE SCHEMA` und `SELECT`); ob ein Katalog fremde
  Einträge filtert oder mit 403 ablehnt, zeigt die [Prüfung](#prüfen-vor-dem-rollout).
* **Das Client-Secret** kommt per `getenv()` aus einem Kubernetes-Secret statt als Klartext in die
  Gateway-Konfiguration. Vor den Sessions verbirgt das nichts: In einer ungehärteten Engine liest jede Session das
  Secret mit `getenv('LAKE_CLIENT_SECRET')`. Geteilte Engines solcher Profile gehören gehärtet
  ([unten](#gehärtete-geteilte-engines)), mit der URL des Katalogs in `allowed_directories`:

  ```yaml
      postStartSQL: |
        SET allowed_directories = ['https://catalog.example.com/api/catalog/'];
        SET allowed_paths = ['/etc/ssl/certs/ca-certificates.crt'];
        SET enable_external_access = false;
        SET lock_configuration = true;
  ```

  Das `initSQL` läuft vor der Härtung, `getenv()` geht dort also noch. Gemessen gegen einen Test-Katalog: Auflisten
  und das Erneuern des Tokens gehen danach weiter (der Token-Endpoint liegt unter dem Präfix), `getenv()` und
  andere URLs sind gesperrt. Ohne den Eintrag scheitert jedes Auflisten, auch ein Quack-`ATTACH`:
  `Permission Error: Cannot access "https://catalog.example.com/api/catalog/v1/namespaces" - file system operations
  are disabled by configuration`. Liest die Engine Daten selbst (`s3://…`), gehören auch deren Präfixe in die
  Liste.
* **`CREATE SECRET` holt das Token sofort;** ist der Token-Endpoint nicht erreichbar, scheitert der Engine-Start.
* Gibt der Katalog Speicher-Credentials aus, braucht die Engine kein eigenes S3-Secret; sonst eines mit Rechten nur
  auf die Daten des Profils.

### Prüfen vor dem Rollout

Mit den Credentials der Rolle (etwa aus einem Pod mit dem ServiceAccount) zeigt die Glue-API, was die Rolle sieht:

```sh
aws glue get-databases --query 'DatabaseList[].Name'          # nur analytics (AccessDenied: siehe unten)
aws glue get-tables --database-name analytics \
  --query 'TableList[].[Name,Parameters.table_type]'           # nur ICEBERG
aws glue get-tables --database-name <fremde-datenbank>         # AccessDenied oder leer
```

Lehnt Glue `get-databases` mit `AccessDenied` ab, erscheint der Katalog in DuckDB leer. Dann erlaubt die Policy
`glue:GetDatabase` und `glue:GetDatabases` zusätzlich auf `database/*`; fremde Namespaces erscheinen danach gelistet,
aber leer.

Maßgeblich ist, was die Engine über den Iceberg-REST-Endpoint sieht. Weil ein Quack-`ATTACH` an einem Platzhalter
scheitern würde, fragt `quack_query()` die Engine direkt (Port-Forward wie unter [Verbinden](#verbinden), Token mit
`?profile=lake-analytics`):

```sql
CREATE SECRET (TYPE quack, TOKEN '…?profile=lake-analytics', SCOPE 'quack:localhost:9494');
-- Nur die freigegebenen Namespaces, jeweils mit Tabellen:
FROM quack_query('quack:localhost:9494',
    'SELECT schema_name, count(*) AS tables FROM duckdb_tables() WHERE database_name = ''lake'' GROUP BY ALL');
-- Muss leer sein:
FROM quack_query('quack:localhost:9494',
    'SELECT schema_name, table_name FROM duckdb_columns() WHERE database_name = ''lake'' AND data_type = ''UNKNOWN''');
```

Danach muss ein Quack-`ATTACH` fehlerfrei durchlaufen, und `information_schema.tables` des angehängten Katalogs zeigt
nur die freigegebenen Namespaces. Die Warnungen von DuckDB zu 403 und nicht ladbaren Tabellen zeigt eine
interaktive DuckDB-CLI mit denselben Credentials und demselben `initSQL`, gefolgt von
`SELECT * FROM duckdb_tables()`.

### Stolpersteine

* **Gehärtete Engines** ([unten](#gehärtete-geteilte-engines)): Nach `SET enable_external_access = false` lehnt
  DuckDB den Provider `credential_chain` ab (`Permission Error: The credential_chain provider cannot be used when
  external access is disabled (enable_external_access)`). Laut Quelltext der Extensions erneuert DuckDB abgelaufene
  Credentials über eben diesen Provider; danach antworten Glue und S3 mit 403, bei IRSA also nach der Sitzungsdauer
  der Rolle (Default eine Stunde). `quackmux validate` warnt bei dieser Kombination. Abhilfe: solche Profile nicht
  härten und Benutzern eigene Engines geben. Eine kurze `maxLifetime` hilft kaum: Eine Engine läuft danach noch bis
  zu `engine.drainTimeout` (Default 1 h) weiter, `maxLifetime` + `drainTimeout` müsste also unter der Laufzeit der
  Credentials bleiben.
* **REST-Kataloge in gehärteten Engines:** Anders als andere Datenbanken aus dem `initSQL` erlaubt DuckDB einen
  Iceberg-Katalog nach der Härtung nicht von selbst. Seine URL gehört in `allowed_directories`
  ([Beispiel](#beispiel-anderer-rest-katalog)).
* **NetworkPolicy:** Die mitgelieferte Policy lässt Engines überallhin außer zum Metadaten-Dienst
  `169.254.169.254`. Das genügt für IRSA (STS), Pod Identity (`169.254.170.23:80`), Glue und S3; wer Egress enger
  fasst, gibt diese Ziele frei. GKE Workload Identity braucht dagegen `169.254.169.252:988`, mit Dataplane V2 auch
  `169.254.169.254:80`, das die mitgelieferte Policy sperrt. Eine zusätzliche Policy für die Engines des Profils (Label `quackmux.io/profile`) darf das
  nur öffnen, wenn der Node-Pool Workload Identity nutzt: Dann gibt der Metadaten-Server nur die Identität des
  ServiceAccounts heraus.
* **Rolle des Nodes:** Ohne ausdrückliche `CHAIN` und ohne Annotation fällt das AWS-SDK auf den Metadaten-Dienst des
  Nodes zurück; die NetworkPolicy sperrt ihn nur mit einem CNI, das sie durchsetzt. Also `CHAIN` angeben,
  `AWS_EC2_METADATA_DISABLED=true` setzen und auf den Nodes IMDSv2 mit Hop-Limit 1 verlangen.
* **Kataloge von Sessions:** Die Identität begrenzt, was das Profil anhängt. Eine Session kann mit eigenen
  Credentials weitere Kataloge anhängen ([Kataloge, die Sessions anhängen](#kataloge-die-sessions-anhängen-resetonidle)).
* **Versionen:** Das Gemessene gilt für DuckDB 2.0.0 mit der Iceberg-Extension `4c0c087`. Extensions ändern ihr
  Verhalten zwischen Releases; das Image legt sie beim Build fest.

Abhilfe in DuckDB selbst, etwa eine `ATTACH`-Option mit erlaubten Namespaces oder eager ohne nicht ladbare Tabellen,
gibt es nicht; verwandt sind [duckdb-iceberg#605](https://github.com/duckdb/duckdb-iceberg/issues/605) und
[#1290](https://github.com/duckdb/duckdb-iceberg/issues/1290). Ein Feature-Request liegt als
[Entwurf](../../docs/upstream/duckdb-iceberg-namespace-filter.md) bereit (noch nicht eingereicht).

## Härtung geteilter Engines

Das Gateway authentifiziert, wählt die Engine und setzt Limits durch. **SQL prüft es nicht**: Innerhalb einer
Engine darf jede Session alles, was DuckDB dort erlaubt.

* **Nicht vertrauenswürdige Benutzer bekommen eigene Engines:** `USER` oder `CONNECTION` (am stärksten: der
  Pod endet mit der Session). Erzwingen lässt sich das mit `profiles.<name>.allowedShareLevels` oder
  `overrides[].allowedShareLevels`, z. B.:

  ```yaml
  overrides:
    - groups: [extern]
      defaults: {shareLevel: CONNECTION}
      allowedShareLevels: [CONNECTION]
  ```

* **`SERVER`- und `GROUP`-Engines teilen Datenbankzustand.** Alle Sessions sehen dieselben Tabellen, Views,
  angehängten Datenbanken und in der Engine angelegten Secrets. `SET GLOBAL` wirkt für alle, Dateien unter
  `/tmp` und die Zugangsdaten der Engine (etwa aus `env`) stehen allen offen. Eine teure Query bremst alle,
  Speicherdruck trifft alle.
* **Server-Funktionen:** Ohne Härtung kann jede Session mit `quack_stop(…)` den Quack-Server einer Engine für alle
  anhalten, mit `quack_serve(…)` weitere Server öffnen und mit `getenv('QUACK_TOKEN')` das Engine-Token lesen. Die
  NetworkPolicy lässt nur das Gateway an Port 9494 der Engines; ein ausgelesenes Token oder ein zusätzlicher
  Server nützt deshalb von außen nichts. Gegen `quack_stop` hilft sie nicht.
* **Gateway und Engines sprechen unverschlüsseltes HTTP.** Das Engine-Token, das SQL und die Ergebnisse aller
  Sessions gehen im Klartext durch das Pod-Netz. Die NetworkPolicy hält andere Pods fern, nicht aber, wer das
  Netz des Nodes mitliest. Wer das ausschließen muss, nimmt ein Service-Mesh mit mTLS oder ein CNI mit
  Verschlüsselung zwischen Nodes (etwa WireGuard).
* **Init- und Post-Start-SQL:** Beide stehen im Secret der Engine (`<pod>-token`, Schlüssel `init.sql` und
  `post-start.sql`), nicht in der Pod-Spec; wer nur Pods lesen darf, sieht sie nicht. Mit Dateizugriff, dem
  DuckDB-Default, kann sie aber jede Session in der Engine aus der Umgebung lesen
  (`read_text('/proc/1/environ')`). Schlüssel im `initSQL` sind also für alle Benutzer der Engine sichtbar;
  besser `PROVIDER credential_chain` mit Workload Identity.
* **Gegenmittel:** ein gehärtetes Profil, siehe [unten](#gehärtete-geteilte-engines).
* **Ressourcen:** `resources.limits` und `settings.memory_limit` je Profil begrenzen eine Engine, `limits.*`
  die Zahl der Engines und Sessions.
* **Laufzeit:** `limits.queryTimeout`, `profiles.<name>.queryTimeout` oder `overrides[].queryTimeout` begrenzen, wie
  lange eine Query laufen darf; danach bricht das Gateway sie ab, sobald ein Request für sie auf die Engine wartet
  ([Design, 5.3](../../docs/design.md#53-query-zeitlimit)). Das Abholen des Ergebnisses zählt mit; `COMMIT` und
  `ROLLBACK` haben kein Limit. Schließt ein Client seine Session, während eine Query läuft, wartet das `DISCONNECT`
  an die Engine, bis das Limit mit ihr fertig ist (die Engine ließe sie sonst weiterlaufen). Eine beantwortete
  Query, deren Ergebnis kein Client abholt, kann auf der Engine weiterrechnen, bis die nächste Query der Session sie
  ersetzt oder die Session endet; eine Grenze, die kein Client umgeht, setzt `SET GLOBAL max_execution_time`
  ([Gehärtete geteilte Engines](#gehärtete-geteilte-engines), „Laufzeit der Engine begrenzen“).
* **Plattenplatz:** Die Auslagerungen aller Sessions einer Engine teilen sich ihre Grenzen
  ([Plattenplatz für Auslagerungen](#plattenplatz-für-auslagerungen)): Eine Session, die viel auslagert, lässt die
  Queries der anderen scheitern. Ohne `lock_configuration` kann sie zudem `max_temp_directory_size` anheben; dann
  räumt das Kubelet die Engine samt allen Sessions.
* **Sandbox:** Wo vorhanden, isoliert eine Sandbox-Runtime die Engines zusätzlich
  (`profiles.<name>.podTemplate.spec.runtimeClassName`, z. B. gVisor).
* **Namespace:** Pod Security `restricted` ist aktiv. Das Gateway darf alle Secrets des Namespace lesen;
  lassen Sie dort nichts anderes laufen.

### Gehärtete geteilte Engines

Für `GROUP`- und `SERVER`-Engines, deren Benutzer einander nicht in allem vertrauen:

```yaml
profiles:
  shared:
    allowedShareLevels: [GROUP, SERVER]
    initSQL: |
      .read /usr/local/share/quackmux/authorize.sql
    postStartSQL: |
      SET enable_external_access = false;
      SET lock_configuration = true;
```

Die Teile brauchen einander:

1. **`postStartSQL`** läuft direkt nach `quack_serve` auf der Verbindung des Init-SQL. Es kommt wie das Init-SQL
   über das Secret der Engine (`QUACKMUX_POST_START_SQL`, Schlüssel `post-start.sql`). Die beiden Einstellungen
   gehören hierher, weil sie vor `quack_serve` den Start verhindern: Das Token kommt per `getenv()`, und
   `quack_serve` braucht Dateizugriff. Der erste Fehler beendet die Engine. Das Feld braucht das Engine-Image
   derselben quackmux-Version oder ein davon abgeleitetes; ältere Images ignorieren `QUACKMUX_POST_START_SQL`
   ohne Meldung. Ob es lief, zeigt das Log der Engine: `quackmux-engine: ran the post-start SQL`. Ein Gateway
   ohne das Feld lehnt die Konfiguration ab; vor einem Rollback des Gateways muss es also heraus.
2. **`SET enable_external_access = false`** sperrt für alle Sessions Dateien, Netz und `getenv()`; Token und
   Init-SQL in `/proc` sind dann nicht mehr lesbar. Es lässt sich nicht wieder einschalten. Zwei Ausnahmen macht
   DuckDB selbst, wenn die Einstellung zur Laufzeit abgeschaltet wird: Sein Temp-Verzeichnis (`/tmp/.tmp`, bei einer
   Datenbankdatei `<datei>.tmp`) und die Dateien der angehängten Datenbanken (die Datenbankdatei samt WAL)
   bleiben für jede Session les- und schreibbar. Eine Session könnte so die Datenbankdatei zerstören (die Engine
   startet danach nie wieder) oder SQL ins Temp-Verzeichnis schreiben, das `IMPORT DATABASE` ungeprüft ausführt.
   Schreiben (`COPY`, `EXPORT DATABASE`) und `IMPORT DATABASE` sperrt deshalb das Makro. Lesen bleibt möglich:
   die Datenbankdatei, die jede Session ohnehin abfragen kann, und die Auslagerungsdateien im Temp-Verzeichnis,
   darin Zwischenergebnisse und temporäre Tabellen anderer Sessions, sobald DuckDB sie auslagert. Wer das
   ausschließen muss, setzt davor `SET temp_directory = ''`; dann lagert DuckDB nichts aus, und große Queries
   scheitern am `memory_limit`.

   Weitere Ausnahmen erlauben `allowed_paths` (Dateien) und `allowed_directories` (Präfixe von Pfaden und URLs),
   ebenfalls davor gesetzt. Für HTTPS und S3 braucht DuckDB dann auch das CA-Bundle:

   ```sql
   SET allowed_directories = ['/data/import/', 'https://data.example.com/lake/'];
   SET allowed_paths = ['/etc/ssl/certs/ca-certificates.crt'];
   SET enable_external_access = false;
   SET lock_configuration = true;
   ```

   Ohne solche Einträge scheitern alle Tabellenfunktionen und Views über Dateien und URLs, auch Views aus dem
   `initSQL`; Datenbanken, die das `initSQL` per `ATTACH` anhängt, erlaubt DuckDB von selbst, Iceberg-Kataloge aber
   nicht ([REST-Katalog](#beispiel-anderer-rest-katalog)). Verzeichnisse in
   `allowed_directories` sollten für den Engine-Benutzer nur lesbar sein (etwa ein read-only Mount). Extensions
   lädt DuckDB nicht mehr, auch nicht per Autoload: Was Sessions brauchen, lädt das `initSQL` (`LOAD spatial;`).
   Im Image sind `quack` und `httpfs` bis dahin schon geladen. `duckdb_extensions()` scheitert.
3. **`SET lock_configuration = true`** sperrt `SET` und `RESET` (außer `schema` und `search_path`) und
   `enable_logging()`. So dreht niemand `quack_authorization_function` oder die Server-Settings zurück. Clients,
   die beim Verbinden selbst `SET`s schicken, scheitern daran; DuckDB-Clients über Quack tun das nicht.
4. **Das Makro `quackmux_authorize`** aus dem Engine-Image
   ([images/engine/authorize.sql](../../images/engine/authorize.sql)) wird `quack_authorization_function`. Der
   Quack-Server ruft es vor jeder Anfrage eines Clients mit ihrem SQL-Text auf, auch vor den Katalog-Abfragen von
   `ATTACH`. Es lehnt Anfragen ab, die eines dieser Wörter enthalten:
   * `quack_*` (Server-Steuerung: `quack_stop`, `quack_serve`, `quack_active_connections`, `quack_identify`, die
     `quack_*`-Settings …) und `quackmux_*` (das Makro selbst);
   * `getenv` und `shell_history` (was die CLI der Engine von stdin gelesen hat);
   * SQL, das nicht im Text der Anfrage steht, umginge jede Textprüfung: `query` vor `(`,
     `json_execute_serialized_sql`, `json_serialize_plan`, `import` mit später `database` und `import_database`
     (`IMPORT DATABASE` führt das SQL von Dateien aus) sowie die externen Ressourcen von DuckDB 2.0
     (`*external_resource*`, `external` mit später `resource`), die Funktionen aufrufen, deren Namen Strings liefern;
   * Dateien und Datenbanken: `copy` mit später `to` oder `from`, `copy_database`, `export` mit später
     `database`, `attach`, `detach` und `connect`;
   * `checkpoint` (`FORCE CHECKPOINT` bricht die Transaktionen aller Sessions ab), `truncate_duckdb_logs` und
     `write_log` (das Log von DuckDB);
   * `create` oder `drop` mit später `secret`, `macro`, `function` oder `trigger` und `add_parquet_key`: Secrets,
     Makros, Trigger und Parquet-Schlüssel gelten für alle Sessions, ein Makro verdeckt sogar eingebaute Funktionen
     und Operatoren gleichen Namens, und ein Trigger führt sein SQL in den Schreibvorgängen anderer Sessions aus;
   * `alter` mit später `database` (`ALTER DATABASE … SET ALIAS` benennt eine Datenbank für alle Sessions um);
   * `schema` mit später `system`.

   Damit lehnt es auch `SELECT connection_id FROM quack_active_connections()` ab, die Anfrage, mit der das Gateway
   nach einem Neustart die Verbindungen der Engine listet, um verwaiste zu schließen
   ([Neustarts und verwaiste Verbindungen](#neustarts-und-verwaiste-verbindungen)). Die Variante
   `quackmux_authorize_listing` lässt genau diesen Text durch, Byte für Byte, ohne etwas davor oder danach; sie
   gehört ins `initSQL` hinter das `.read`:

   ```yaml
       initSQL: |
         .read /usr/local/share/quackmux/authorize.sql
         SET GLOBAL quack_authorization_function = 'quackmux_authorize_listing';
   ```

   Das Makro kann das Gateway nicht von Clients unterscheiden (es sieht nur Verbindungs-ID und Text, und das
   Gateway meldet sich mit dem Engine-Token an wie die Sessions, die es weiterreicht), also darf mit der Variante
   jede Session das Listing abfragen. Die Verbindungs-IDs sind aber Bearer-Credentials: Nach dem Handshake bedient
   der Quack-Server eine Nachricht allein anhand ihrer Verbindungs-ID. Wer Port 9494 der Engine direkt erreicht,
   kann mit einer gelisteten ID die Verbindung einer anderen Session benutzen, am Gateway und seinem Audit-Log
   vorbei: ihre temporären Tabellen und zwischengespeicherten Ergebnisse lesen, SQL in ihrer Transaktion ausführen,
   ihre Query abbrechen oder sie schließen. Die Variante passt deshalb nur, wenn außer dem Gateway niemand den Port
   erreicht: in Kubernetes mit der NetworkPolicy aus `base` und einem CNI, das sie durchsetzt, beim `static`- und
   `process`-Provider nur hinter einer Firewall, die allein das Gateway an den Port lässt.

   Bis das `postStartSQL` beide Einstellungen gesetzt hat, lehnt es jede Anfrage ab: Vorher ist die Engine nicht
   gehärtet, und mit Dateizugriff ließe sich eine Textprüfung umgehen. Das `.read` gehört vor ein `USE` im
   `initSQL`: Der Quack-Server sucht die Funktion auf einer neuen Verbindung in der Default-Datenbank, sonst
   scheitert jede Anfrage („quackmux_authorize does not exist“). Abgelehnte Anfragen scheitern beim Client
   mit `Authorization callback failed: … quackmux_authorize: not allowed on this engine: "quack_stop"` bzw.
   `… the engine is not hardened yet …; try again`.

   Mit `catalogViews: true` bleibt das Profil wie oben. Das Gateway setzt nach dem `initSQL` die Variante mit Views
   der gewählten Funktion; sie prüft zuerst genauso und schreibt nur zugelassene Katalogabfragen um
   ([Ungelöste Tabellen als Views](#ungelöste-tabellen-als-views-catalogviews)).

**Laufzeit der Engine begrenzen:** `SET GLOBAL max_execution_time = <ms>` vor `SET lock_configuration = true` lässt
die Engine jede Anweisung nach dieser Zeit abbrechen („Query exceeded maximum execution time“), auch eine, deren
Ergebnis kein Client abholt und die das Query-Zeitlimit des Gateways deshalb nicht trifft (siehe „Laufzeit“ oben).
Mit `lock_configuration` können Sessions den Wert nicht ändern. Im gehärteten Profil gehört die Zeile ins
`postStartSQL` vor `lock_configuration`, ohne Härtung ins `initSQL`, gefolgt von `SET lock_configuration = true`
(im `initSQL` mit DuckDB 2.0.0 geprüft); mit `catalogViews` gehört `lock_configuration` auch dann ins
`postStartSQL` ([Ungelöste Tabellen als Views](#ungelöste-tabellen-als-views-catalogviews)). Ohne `GLOBAL`, also
auch über `settings`, gilt der Wert nur für die Verbindung des Init-SQL, nicht für die Sessions.

Mit dem `process`-Provider gilt dasselbe Profil, nur mit dem absoluten Pfad von `images/engine/authorize.sql` im
`.read`. Dort laufen die Engines als Benutzer des Gateways: Ohne Härtung liest und schreibt jede Session, was
dieser Benutzer darf (die Konfiguration des Gateways, die Umgebung der anderen Engines samt Token, `~/.duckdbrc`,
das die nächste Engine ausführt), und führt so auch Befehle als dieser Benutzer aus. Ungehärtet taugt der Provider
nur für vertrauenswürdige Clients. Für Engines des `static`-Providers setzen Sie `QUACKMUX_INIT_SQL` und
`QUACKMUX_POST_START_SQL` am Engine-Image selbst ([images/engine/README.md](../../images/engine/README.md),
„Sicherheit“); `initSQL` und `postStartSQL` eines Profils wirken dort nicht, `quackmux validate` warnt.

**Umstellen:** Ein geändertes `initSQL` oder `postStartSQL` ändert den Spec-Hash, aber laufende Engines bleiben
ungehärtet, bis sie enden (`engine.replaceOnSpecChange`): Die alten Engines nicht persistenter Profile nehmen keine
neuen Sessions mehr an, ihre bestehenden laufen höchstens `engine.drainTimeout` weiter. Persistente Profile schicken
neue Sessions weiter auf die alte Engine, bis sie keine mehr hat, spätestens `engine.drainTimeout` lang; startet das
Gateway dabei neu (etwa wegen der geänderten ConfigMap), frühestens nach `engine.recoveryGrace`
([Persistente Daten](#persistente-daten)). Sofort wirkt die Härtung so: in `GET /api/v1/engines` die Engines des
Profils mit `"specCurrent": false` suchen und mit `DELETE /api/v1/engines/{id}` beenden; das schließt ihre Sessions.

**Was das garantiert** (geprüft mit DuckDB 2.0.0 und dem Engine-Image: die 224 Fälle in
[images/engine/authorize-cases.tsv](../../images/engine/authorize-cases.tsv), die der Selbsttest des Images direkt
mit beiden Varianten und Szenario j des Compose-Tests durch das Gateway mit `quackmux_authorize_listing` ausführt):

* Eine Anfrage mit einem der Wörter läuft nicht, wie auch immer es geschrieben ist: in Groß- und Kleinbuchstaben,
  in `"…"` oder `` `…` ``, qualifiziert (`system.main.quack_stop`), mit Kommentaren oder Unicode-Leerzeichen vor
  der Klammer, in einer CTE oder einem `UNION`, in `PREPARE` oder `EXPLAIN`, als zweites Statement, über
  `remote.query(…)`. DuckDB kennt keine andere Schreibweise eines Namens: Bezeichner haben keine
  Escape-Sequenzen, und Namen vergleicht DuckDB nur für ASCII-Buchstaben ohne Groß- und Kleinschreibung.
* Die Wege von DuckDB 2.0.0 und der Extensions des Images, SQL auszuführen, das nicht im Text der Anfrage steht,
  sind gesperrt (`query_table()` erreicht nur Tabellen). Clients können deshalb weder das Makro noch die
  eingebauten Funktionen, die es aufruft, ersetzen oder verdecken, und die Einstellungen nicht zurückdrehen.
* Keine Session schreibt Dateien der Engine: nicht die Datenbankdatei, nicht ihr WAL, nicht das Temp-Verzeichnis.
* Token, Umgebung und der Text von Init- und Post-Start-SQL bleiben unlesbar: kein `getenv()`, kein `/proc`, kein
  `shell_history()`, und `FROM _` (das letzte Ergebnis der CLI der Engine) zeigt nur `started`.
* `ATTACH`, Katalog, Queries, Transaktionen, temporäre Tabellen, Views, Schemas, Uploads, Downloads und `COPY` auf
  der Seite des Clients laufen wie ohne Härtung, ebenso das Stoppen der Engine (`quack_stop`, `FORCE CHECKPOINT`).
* Das Gateway schickt außer Handshake, Heartbeats, `DISCONNECT` und `CANCEL` nur das Listing der Verbindungen.
  `quackmux_authorize` lehnt es ab; `quackmux_authorize_listing` lässt genau diesen Text durch und lehnt jede
  Abwandlung ab (andere Schreibweise oder Spalten, Leerzeichen, ein Kommentar, ein zweites Statement).

Ein eigenes Image (andere DuckDB-Version, weitere Extensions) prüft `docker run --rm --entrypoint
quackmux-engine-selftest <image>` mit denselben Fällen; eine laufende gehärtete Engine oder ein Gateway davor
prüft `QUACK_TOKEN=<token> quackmux-authorize-test <host>:<port>` aus dem Image, mit `QUACKMUX_TEST_LISTING=1`
für eine Engine mit `quackmux_authorize_listing`.

**Was es nicht garantiert:**

* Mit `quackmux_authorize_listing` kann jede Session die Verbindungs-IDs der Engine lesen; wer zusätzlich den
  Port der Engine erreicht, benutzt damit fremde Verbindungen (siehe oben). `quackmux_authorize` gibt die IDs
  nicht heraus.
* Das Makro prüft Text, nicht Bedeutung: Es ist eine Sperrliste. Funktionen und Anweisungen, die eine spätere
  DuckDB-Version oder eine geladene Extension mitbringt, sperrt es nicht. Prüfen Sie die Liste nach jedem Update von
  DuckDB oder den Extensions des Images (`SELECT function_name FROM duckdb_functions()`, Selbsttest).
* Fehlalarme: Auch ein Wort in einem String oder Kommentar führt zur Ablehnung (`SELECT 'attach'`, `-- getenv`,
  `CREATE TABLE notizen AS SELECT 'secret'`, `SELECT 'copy' FROM t`), ebenso ein Wert in einem Filter, den der
  Client an die Engine weiterreicht (`WHERE art = 'connect'`). Makros, Funktionen und Secrets können Clients
  nicht anlegen, Dateien auf der Engine nicht schreiben, auch nicht mit `COPY` auf der Engine.
* Daten trennt es nicht: Jede Session liest und ändert alle Tabellen und angehängten Datenbanken der Engine und
  liest die Auslagerungsdateien (siehe oben). Was das Init-SQL anlegt, sieht jede Session: Pfade angehängter
  Datenbanken (`duckdb_databases()`), Definitionen von Views und Makros (`duckdb_views()`, `duckdb_functions()`),
  Name, Scope und `KEY_ID` von Secrets (`duckdb_secrets()`, Werte geschwärzt), alle Einstellungen
  (`duckdb_settings()`) und den Pfad der Datenbank. Zugangsdaten gehören deshalb weder in `ATTACH`-Strings noch in
  Views, Makros oder `SET`-Anweisungen, sondern in Secrets, am besten mit `PROVIDER credential_chain`. Teure
  Queries bremsen weiter alle.
* Beim Start antwortet `GET /`, und damit die Readiness-Probe, schon während das `postStartSQL` läuft. Sessions,
  die in diesem Moment kommen, lehnt das Makro ab; ohne das Makro liefen ihre Anfragen ungehärtet. Halten Sie das
  `postStartSQL` kurz.
* Jede Anfrage kostet rund 2 ms mehr, weil der Quack-Server das Makro bei jedem `PREPARE` neu übersetzt (gemessen:
  2,1 ms ohne, 4,3 ms mit Makro für eine triviale Query).

## Fehlersuche

```sh
kubectl -n quackmux logs deployment/quackmux -f
kubectl -n quackmux get pods -l app.kubernetes.io/component=engine -L quackmux.io/share-level,quackmux.io/profile
kubectl -n quackmux describe pod quack-user-alice-x7k2p
kubectl -n quackmux logs quack-user-alice-x7k2p
kubectl -n quackmux get events --sort-by=.lastTimestamp
kubectl -n quackmux get pvc -l app.kubernetes.io/component=engine-data -L quackmux.io/share-level,quackmux.io/profile
```

Mit `overlays/ha` zeigt `logs deployment/quackmux` irgendeinen bereiten Pod, nicht unbedingt den Leader; den zeigt
`kubectl -n quackmux logs -l app.kubernetes.io/component=gateway,quackmux.io/leader=true -f`.

| Symptom | Ursache und Abhilfe |
|---|---|
| Engine-Pod bleibt `Pending`; Client: `quackmux: could not provide an engine: engine did not become ready in time (3m0s)` | Zu wenig CPU, Speicher oder ephemerer Speicher für die Requests des Profils (Events: `Insufficient cpu`, `Insufficient memory`, `Insufficient ephemeral-storage`), ResourceQuota, NodeSelector oder Taints passen nicht. `kubectl describe pod` zeigt den Grund in den Events. Requests verkleinern, Nodes ergänzen oder `startupTimeout` erhöhen (etwa wenn der Cluster-Autoscaler erst einen Node startet). |
| `Out of Memory Error: failed to offload data block … This limit was set by the 'max_temp_directory_size' setting.` | Die Query braucht mehr Platz zum Auslagern, als `settings.max_temp_directory_size` des Profils erlaubt. Nur sie scheitert, Session und Engine bleiben; auf einer geteilten Engine zählen die Auslagerungen aller Sessions zusammen. Mehr Speicher (`memory_limit` und `limits.memory`) oder die Grenze zusammen mit `limits.ephemeral-storage` anheben ([Plattenplatz für Auslagerungen](#plattenplatz-für-auslagerungen)). |
| `quackmux: session closed: engine failed: engine container terminated: Completed (exit code 0)` oder `… engine failed: pod failed: Evicted: …`; Event `Evicted` am Engine-Pod: `Pod ephemeral local storage usage exceeds the total limit of containers …` | Das Kubelet hat die Engine geräumt: Der Pod belegte mehr als `limits.ephemeral-storage` (Auslagerungen und andere Dateien in `/tmp`, Container-Log). Die Engine beendet sich dabei sauber; in Kubernetes 1.37 endet der Pod deshalb als `Succeeded` ohne Grund, und nur sein Event nennt die Räumung (`kubectl -n quackmux get events --field-selector involvedObject.name=<pod>`). Setzt Kubernetes den Grund am Pod, steht er in der Meldung (`pod failed: Evicted: …`). Alle Sessions der Engine enden, das nächste `ATTACH` startet eine neue. Meist hat auf einer Engine ohne `lock_configuration` eine Session die Grenze per `SET GLOBAL max_temp_directory_size` angehoben oder selbst Dateien nach `/tmp` geschrieben; sonst liegt `max_temp_directory_size` zu nah am Limit. Mit `The node was low on resource: ephemeral-storage` war stattdessen die Platte des Nodes voll: Die kleinen Requests überbuchen sie, und das Kubelet räumt zuerst Pods, die mehr als ihren Request belegen ([Plattenplatz für Auslagerungen](#plattenplatz-für-auslagerungen)). Der geräumte Pod bleibt `engine.failedRetention` lang stehen. |
| `quackmux: session closed: engine failed: … gateway deadline passed at …: no gateway renewed it, the engine stops itself`; Engine-Pod `Succeeded`, Log der Engine: `gateway deadline passed at …` | Kein Gateway hat die Deadline der Engine `engine.gatewayTimeout` lang verlängert, also hat sie sich selbst gestoppt ([Engines ohne Gateway](#engines-ohne-gateway-enginegatewaytimeout)). Die üblichen Gründe: Das Gateway war so lange weg (0 Replikas, Crash-Schleife), die Verlängerungen sind gescheitert (Gateway-Log `renewing the gateway deadline of an engine failed`: API-Server, RBAC `patch` auf Pods), oder die Uhren von Gateway und Node gehen auseinander (Gateway-Log `the gateway's clock differs …`). Das nächste `ATTACH` startet eine neue Engine. |
| Gateway-Log (Error): `engine deadlines were not renewed for more than half of engine.gatewayTimeout …` | Bei diesen Engines ist mehr als die halbe Frist ohne Verlängerung verstrichen. Das kommt einmal nach einem langen Ausfall des Gateways vor (die erste Runde verlängert sie wieder) oder während die Verlängerungen scheitern (Warnungen `renewing the gateway deadline … failed` davor). Scheitern sie weiter, stoppen sich die Engines nach Ablauf der Frist. API-Zugang und RBAC prüfen. Läuft gerade ein Rollback auf ein Gateway ohne Deadline, die Deadline vorher abschalten ([Engines ohne Gateway](#engines-ohne-gateway-enginegatewaytimeout), „Rollback“). |
| Gateway startet nicht: `profiles.<name>: the engine container mounts /var/run/quackmux/gateway, which the gateway deadline (engine.gatewayTimeout) uses` | Das `podTemplate` des Profils mountet etwas auf das Verzeichnis der Gateway-Deadline oder darunter. Den Mount verlegen, oder `profiles.<name>.gatewayTimeout: 0` setzen (dann ohne Deadline). |
| Gateway-Log: `the gateway's clock differs from the API server's …` | Die Uhr des Gateway-Nodes weicht mehr als eine Minute von der des API-Servers ab. Engines vergleichen ihre Deadline mit der Uhr ihres Nodes und könnten zu früh oder zu spät stoppen. Uhren per NTP synchronisieren. |
| `ImagePullBackOff` / `ErrImagePull` | Image-Name oder Tag falsch, Registry nicht erreichbar, private Registry ohne `imagePullSecrets`. Gateway: Deployment patchen; Engines: `profileDefaults.image` und `profileDefaults.imagePullSecrets` (oder dieselben Felder in `profiles.<name>`, wenn eine Größe sie überschreibt). kind: Images mit `kind load docker-image` laden. Fehlgeschlagene Engine-Pods bleiben `engine.failedRetention` (10 min) zur Analyse stehen. |
| Gateway-Log: `launch failed: … violates PodSecurity "restricted…"` | Ein Pod-Template des Profils enthält einen Container ohne gehärteten Security-Context (z. B. einen Sidecar). Template anpassen oder den Namespace bewusst auf `enforce: baseline` stellen. |
| Gateway-Pod in `CrashLoopBackOff` | `kubectl -n quackmux logs deployment/quackmux --previous` (mit `overlays/ha`: `kubectl -n quackmux logs <pod> --previous`, sonst wählt kubectl einen bereiten Pod): Konfigurationsfehler (unbekanntes Feld), fehlende oder ungültige `users.yaml`, Session-Key kürzer als 16 Bytes. |
| `Authentication failed` | Token unbekannt (in `users.yaml` gehört das sha256 des Tokens ohne `?…`), abgelaufen (`expires`) oder der Benutzer ist `disabled`. Passt der `SCOPE` des Secrets nicht zum Ziel des `ATTACH` (anderer Host oder Port, `localhost` statt `127.0.0.1`), verwendet der Client das Secret nicht. Gateway-Log: `authentication failed` mit Grund; Metrik `quackmux_auth_failures_total`. |
| `quackmux: session closed: idle timeout (6h0m0s). DETACH and ATTACH again to reconnect.` | Die Session hat länger als `session.idleTimeout` keine Query geschickt; Heartbeats zählen nicht. `DETACH` und erneut `ATTACH`, oder `session.idleTimeout` erhöhen (`0s` schaltet ab). Verwandte Gründe: `heartbeat lease expired` (der Client war länger als Lease plus `heartbeatGrace` stumm), `max lifetime`, `engine …` (Engine beendet oder ausgefallen). |
| `INTERRUPT Error: quackmux: the query ran longer than its time limit of 30m0s (profiles.adhoc.queryTimeout) and was cancelled` | Das Query-Zeitlimit ist abgelaufen; die Meldung nennt die Einstellung (`limits.queryTimeout`, `profiles.<name>.queryTimeout` oder `overrides[].queryTimeout`). Die Engine hat den Abbruch bestätigt, die Session bleibt nutzbar. Lief die Query in einer Transaktion (der DuckDB-Client öffnet eine für jede schreibende Anweisung), ist diese abgebrochen, und der Client rollt sie zurück. Das Abholen des Ergebnisses zählt mit, langsame Clients mit großen Ergebnissen brauchen also ein großzügiges Limit. Gateway-Log `query cancelled at its time limit` mit `cancel=cancelled`, Metrik `quackmux_query_timeouts_total{result="cancelled"}`. |
| `INTERRUPT Error: quackmux: the query ran longer than its time limit of 30m0s (profiles.adhoc.queryTimeout); the gateway could not cancel it on the engine, so it may still be running` | Wie oben, aber das CANCEL ist gescheitert (Engine nicht erreichbar, keine frische Lease, oder die Query hatte `query_uuid {0,0}` und nach ihr kam schon ein weiteres PREPARE der Session). Die Query kann auf der Engine weiterlaufen und belegt sie, bis die nächste Query der Session sie ersetzt oder die Session endet. Gateway-Log mit `cancel=failed` und `err`, Metrik `quackmux_query_timeouts_total{result="failed"}`. Eine schreibende Anweisung erst wiederholen, wenn klar ist, ob sie geschrieben hat. |
| `quackmux: the session has 64 queries that are not over, the most the gateway follows; it did not forward this request. Cancel those queries or reconnect.` | Nur mit Query-Zeitlimit: Die Session hat 64 Queries, die die Engine noch ausführen kann, weil der Client viele PREPAREs zugleich offen hat (der DuckDB-Client tut das nicht). Das Gateway leitet dann keine weiteren weiter, statt eine laufende Query zu vergessen und ihr Limit zu verlieren. Queries, deren Abbruch scheiterte, zählen nicht mit. Ein CANCEL des Clients beendet die beantworteten Queries, die übrigen enden mit ihrer Antwort oder ihrem Limit; `DETACH` und `ATTACH` öffnet eine neue Session. Metrik `quackmux_requests_total{outcome="too_many_queries"}`. Der Request lief nicht. |
| `quackmux: session closed: the engine no longer knows this connection. DETACH and ATTACH again to reconnect.` | Nach einem Neustart oder einer Übernahme fand das Gateway die Verbindung des Clients nicht mehr auf seiner Engine: Die Engine hat inzwischen neu gestartet, oder der Client war länger fort als die Engine-Lease seiner Verbindung (`session.backendHeartbeatTimeout`), und die Engine hat sie entfernt ([Neustarts und verwaiste Verbindungen](#neustarts-und-verwaiste-verbindungen)). `DETACH` und erneut `ATTACH`. |
| Gateway-Log: `cannot list the connections of a recovered engine: its orphaned connections stay open` | Das Gateway kann die verwaisten Verbindungen dieser Engine nicht schließen; sie bleiben bis zum Ende der Engine. Mit `hint` zu 2048: Die Engine hat mehr als 2048 Verbindungen. Sonst war die Engine nicht erreichbar. |
| Gateway-Log: `not closing orphaned connections: the authorization function of the engine refuses the listing` | Die gehärtete Engine läuft mit `quackmux_authorize` (oder einem älteren oder eigenen Makro), das das Listing ablehnt; ihre verwaisten Verbindungen bleiben bis zum Ende der Engine. Erreicht außer dem Gateway niemand ihren Port, lässt `quackmux_authorize_listing` das Listing durch ([Gehärtete geteilte Engines](#gehärtete-geteilte-engines)). |
| `Failed to send message` oder SSL-Fehler beim `ATTACH` | HTTPS und HTTP passen nicht zusammen. Ohne `server.tls` spricht das Gateway Plain HTTP; für jeden Host außer `localhost` braucht der Client dann `(DISABLE_SSL true)`. Umgekehrt darf `DISABLE_SSL` nicht gesetzt sein, wenn Gateway oder Load Balancer TLS sprechen (das Gateway antwortet sonst mit HTTP 400); `localhost` (Port-Forward) braucht dann einen Pin oder `(DISABLE_SSL false)` ([docs/tls.md](../../docs/tls.md#fehlermeldungen)). Steht ein L7-Proxy davor, sind auch dessen Timeouts und Body-Limits verdächtig (siehe „Verbinden“). |
| `quackmux: gateway is not ready: not the leader` | Ein Follower hat den Request abgelehnt, statt ihn an den Leader weiterzuleiten: ein Gateway bis 0.2.x (etwa im ersten Rollout auf diese Version), oder der Request trug schon den Header `X-Quackmux-Relay`, und einen Request leitet kein Gateway ein zweites Mal weiter. Der Request lief nicht. Neuere Follower leiten weiter (nächste Zeile). |
| HA, Gateway-Log eines Followers (Warnung): `Quack requests reach this replica, although it does not lead; it relays them to the leader …` | Quack-Traffic erreicht einen Follower: ein Port-Forward auf einen bestimmten Pod, Clients, die Pod-IPs ansprechen, oder ein Service ohne `quackmux.io/leader: "true"` im Selektor. Die Requests funktionieren (der Follower leitet sie an den Leader weiter, `quackmux_requests_total{outcome="relayed"}`), kosten aber einen zusätzlichen Weg durch das Pod-Netz und Puffer auf beiden Replikas. `svc/quackmux` verwenden bzw. den Selektor ergänzen. |
| HA, Gateway-Log (Warnung): `Quack requests reach this replica, although it does not lead (quackmux_requests_total{outcome="not_leader"}) …` | Ein Request mit dem Header `X-Quackmux-Relay` erreichte einen Follower, und der Header ließ sich nicht prüfen (dazu kommt `ignoring an invalid X-Quackmux-Relay header`, Zeile unten): meist ein Client, der den Header selbst mitschickt, oder Replikas mit verschiedenen Session-Keys; trotz des Wortlauts liegt es dann nicht am Selektor eines Service. Einen gültig weitergeleiteten Request, der während eines Leader-Wechsels einen Follower erreicht, meldet das Gateway nur auf Debug-Level (`a relayed request reached this replica, which does not lead`); die weiterleitende Replika versucht es erneut. |
| `quackmux: gateway is not ready: …; no gateway served within ha.handoverTimeout` | Nur mit HA: Der Request wartete auf eine bedienende Replika (bei einem Leader, der übergibt, oder bei einem Follower), und binnen `ha.handoverTimeout` bediente keine, oder keine war erreichbar. Metrik `quackmux_requests_total{outcome="held_timeout"}`. Bei einer Übergabe war kein Follower bereit oder konnte nicht übernehmen (`/readyz` und Log des Followers, Rechte auf die Lease, Platz für einen neuen Pod); der alte Leader loggt dann `no other gateway serves within ha.handoverTimeout` mit dem Grund. War der Nachfolger nicht erreichbar, nennt die Zeile `could not relay a request to the gateway that serves` den letzten Fehler, etwa eine NetworkPolicy, die Port 9494 zwischen den Gateway-Pods sperrt. Der Request lief nicht und kann wiederholt werden. |
| `quackmux: gateway is not ready: …; relaying the request to the gateway that serves failed (…); the request did not run, try again` | Nur mit HA: Eine bedienende Replika gab es, aber das Weiterleiten scheiterte, bevor etwas hinausging, und nicht an der Zeit: etwa ein anderes TLS-Zertifikat (siehe unten) oder das Herunterfahren der weiterleitenden Replika. Die Klammer nennt den Fehler, ebenso die Log-Zeile `could not relay a request to the gateway that serves`. Metrik `quackmux_requests_total{outcome="relay_failed"}`, `quackmux_hold_seconds{result="relay_failed"}`. Der Request lief nicht und kann wiederholt werden. |
| `quackmux: the connection to the serving gateway broke after the request was sent; it may have run: …`, `quackmux: the serving gateway broke off its answer; the request may have run`, `quackmux: the serving gateway answered HTTP …` oder `quackmux: the gateway is shutting down; the request was relayed to the serving gateway, cancelled, and may have run.` | Nur mit HA: Der Request ging an die bedienende Replika weiter, dann brach die Verbindung ab (die Replika endete oder startete neu, Netzwerk), oder die weiterleitende Replika erreichte das Ende ihres Drains (`server.drainTimeout`). Metrik `outcome="relay_failed"`, Gateway-Log `relaying a request failed after it was sent`. Der Request kann gelaufen sein: eine schreibende Anweisung erst wiederholen, wenn klar ist, ob sie geschrieben hat. |
| HA, Gateway-Log: `relaying to another gateway replica failed: it presents another TLS certificate than this replica …` | Mit `server.tls`: Die Replikas liefern verschiedene Zertifikate aus, und die weiterleitende findet das der anderen auch nicht in ihrer eigenen Zertifikatsdatei. Alle Replikas müssen dasselbe Secret mounten; nach einer Erneuerung erst neu starten, wenn das Kubelet die Datei aktualisiert hat (nicht mit `subPath`). Bis dahin bekommen weitergeleitete Requests „…; relaying the request to the gateway that serves failed (…); the request did not run, try again“ (`outcome="relay_failed"`; sie liefen nicht). |
| HA, Gateway-Log: `ignoring an invalid X-Quackmux-Relay header …` | Ein Request trug den Header, aber er ließ sich nicht prüfen: Die Signatur passt zu keinem Session-Key dieser Replika (`another session key?`, etwa ein ausgelassener Schritt beim [Session-Key wechseln](#session-key-wechseln)), die Uhren der Replikas liegen mehr als 60 s auseinander, oder ein Client schickt den Header selbst. Der Request wird trotzdem bedient, zählt aber mit der Adresse der weiterleitenden Replika statt der des Clients (Logs, Audit-Log, Admin-API). |
| HA: Gateway-Pod bleibt `0/1 READY`, `/readyz` meldet `label quackmux.io/leader of pod … not yet removed: …` | Der Pod kann sein Leader-Label nicht entfernen, meist weil die API nicht erreichbar ist; bis dahin bekommt er keinen Traffic. `waiting to campaign for leadership` ist in den ersten `3 × ha.retryPeriod` nach dem Start normal, `stepping down: the lease is no longer fresh` bei einem Leader, der seine Lease verloren hat, bis zu seinem Neustart als Follower. |
| HA: Follower bleibt `0/1 READY`, `/readyz` meldet `no request for lease … has succeeded …`, Log: `Error retrieving lease lock … forbidden` | Der Follower darf die Lease nicht nutzen oder erreicht die API nicht und könnte nie übernehmen: Im Namespace der Lease (`ha.namespace`, sonst der Engine-Namespace) fehlen Role und RoleBinding aus `base/rbac.yaml`. |
| HA: Leader bleibt `0/1 READY` mit `starting up`, Service ohne Endpunkt, Log: `not allowed to list/watch engine pods …` | Der Leader kann seine Engine-Registry nicht synchronisieren, und solange er die Lease verlängert, übernimmt niemand. Rechte im Engine-Namespace ergänzen (`base/rbac.yaml`); danach bedient er ohne Neustart. |
| HA: Gateway startet nicht, Log: `ha: leader election needs the gateway to run as a Kubernetes pod …`, `ha: the gateway pod … does not exist`, `ha: the gateway may not label its pod …` oder `ha: this replica could never lead …` | `POD_NAME` und `POD_NAMESPACE` fehlen oder nennen nicht diesen Pod (Downward-API wie in `base/deployment.yaml`), der Role fehlt `patch` auf Pods im Namespace des Gateways, oder im Namespace der Lease oder der Engines fehlen Role und RoleBinding (`base/rbac.yaml`; die Meldung nennt die fehlenden Rechte). |
| `quackmux: gateway is not ready: stepping down: the lease is no longer fresh` | Die Verbindung des Clients führte noch zu einem Leader, der seine Lease verloren hat (etwa nach einem Einfrieren); er startet als Follower neu. Bis dahin leitet er Requests an den neuen Leader weiter: Die Meldung kommt nur von einem Gateway bis 0.2.x, mit dem Zusatz `; no gateway served within ha.handoverTimeout`, wenn binnen `ha.handoverTimeout` kein Leader bediente, oder mit dem Zusatz `; relaying the request to the gateway that serves failed (…); the request did not run, try again` (Zeilen oben). Der Request lief nicht und kann wiederholt werden. |
| `quackmux: gateway is not ready: shutting down` | Ohne HA: Der Request erreichte das Gateway kurz vor dem Schließen des Ports. Mit `overlays/ha` leitet ein Gateway, das herunterfährt, Requests an den Nachfolger weiter; die Meldung kommt dort nur mit dem Zusatz `; no gateway served within ha.handoverTimeout` oder `; relaying the request to the gateway that serves failed (…); the request did not run, try again` (Zeilen oben) oder von einem Gateway bis 0.2.x. Der Request lief nicht und kann wiederholt werden. |
| `quackmux: the gateway is shutting down; the query was cancelled and may not have run. Run it again.` | Die Query wartete beim Herunterfahren noch auf ihre Engine, als `server.drainTimeout` fast abgelaufen war; das Gateway hat sie dort abgebrochen ([Neustarts](#neustarts-und-verwaiste-verbindungen)). Neu ausführen. Kommt das bei jedem Rollout vor, laufen Queries länger als der Drain: mit `overlays/ha` `server.drainTimeout` und die Grace-Period erhöhen (bis 600 s, siehe [Hochverfügbarkeit](#hochverfügbarkeit-overlaysha)); ohne HA verlängert ein längerer Drain jede Unterbrechung. |
| `quackmux: the gateway is shutting down; the query did not run. Run it again.` | Nur mit Query-Zeitlimit: Das PREPARE wartete noch auf den Abbruch einer früheren Query der Session, als das Gateway kurz vor Ende von `server.drainTimeout` die wartenden Queries beantwortete. Die Query lief nicht. |
| `Permission Error: quackmux: connections from quackmux engines are refused: a session on engine "…" attached a quackmux gateway, which would route it back to an engine` | Eine Session hat ihre Engine ein quackmux-Gateway anhängen lassen (`ATTACH 'quack:…'` in `remote.query` oder `quack_query`), oft das eigene über den Ingress. Das Gateway lehnt Verbindungen von Engines ab, sonst hielte die Engine eine Session zu sich selbst, bliebe belegt und listete jede Tabelle doppelt ([Schleifenschutz](#engines-die-ein-gateway-anhängen-schleifenschutz)). Daten der eigenen Engine direkt abfragen; Daten einer anderen Engine über den Client holen, der beide anhängt. Ist die Verbindung gewollt (etwa zu einer anderen quackmux-Installation), braucht das `ATTACH` eine eigene Kennung: `CLIENT_ID '…'`. |
| `Binder Error: Failed to bind remote table … while attaching quack catalog "…": Catalog Error: Type with name UNKNOWN does not exist!` | Auf der Engine hängt ein Iceberg-Katalog, und DuckDB listet die genannte Tabelle mit einer Platzhalterspalte (`SQL: CREATE TABLE …(__ UNKNOWN)`). **Lazy angehängt** (von einer Session oder im `initSQL` ohne `TABLE_RESOLUTION 'eager'`; `quackmux validate` warnt beim `initSQL`): `DETACH` und erneutes `ATTACH` helfen nicht, solange die Engine ihn hat: Engine beenden (`DELETE /api/v1/engines/{id}`) oder `engine.idleTimeout` abwarten. Dauerhaft: `catalogViews: true` im Profil ([Ungelöste Tabellen als Views](#ungelöste-tabellen-als-views-catalogviews)). Hat das Profil `catalogViews` schon, erkennt es die Katalogabfrage dieser Client-Version nicht (siehe unten), oder SQL aus `QUACKMUX_INIT_SQL_FILE` bzw. `QUACKMUX_POST_START_SQL_FILE` hat danach die Autorisierungsfunktion ersetzt (`quackmux validate` warnt bei diesen Variablen). **Eager im `initSQL`:** Die Tabelle lässt sich nicht laden (keine Iceberg-Tabelle, etwa CUR-Tabellen in Glue, oder kein Recht); die Identität des Profils einschränken: [Kataloge pro Profil einschränken](#kataloge-pro-profil-einschränken), oder `catalogViews: true`. |
| Gateway-Log `catalogViews does not recognize the catalog query of this client version` (Warnung), Metrik `quackmux_catalog_queries_total{kind="unknown"}` steigt | Ein Client fragt den Katalog mit einem Text ab, den `catalogViews` nicht kennt, meist eine neuere DuckDB-Version (`clientVersion` im Log). Die Engine liefert ihm den Katalog unverändert, sein `ATTACH` scheitert also wieder an ungelösten Iceberg-Tabellen. Die Abfrage steht im Log (`sql`); quackmux aktualisieren oder ein Issue mit ihr eröffnen. Bis dahin hilft `TABLE_RESOLUTION 'eager'` für Kataloge im `initSQL`. |
| Engine startet nicht, Log: `Invalid Input Error: Cannot change configuration option "quack_authorization_function" - the configuration has been locked` | Profil mit `catalogViews`, dessen `settings` oder `initSQL` `lock_configuration` setzen: Das Gateway setzt die Autorisierungsfunktion nach dem `initSQL`. `lock_configuration` gehört ins `postStartSQL` ([Gehärtete geteilte Engines](#gehärtete-geteilte-engines)); `quackmux validate` warnt. |
| Engine startet nicht, Log: `catalogViews: the init SQL sets quack_authorization_function = '…', which catalog views cannot extend` | Das `initSQL` oder `settings` setzen eine eigene Autorisierungsfunktion (`quackmux validate` warnt). `catalogViews` erweitert nur `quackmux_authorize` und `quackmux_authorize_listing` aus `authorize.sql`; die eigene Funktion um `quackmux_catalog_views(sql)` ergänzen und `catalogViews` ausschalten ([Ungelöste Tabellen als Views](#ungelöste-tabellen-als-views-catalogviews)). |
| Iceberg-Katalog oder ein Namespace erscheint leer (`duckdb_tables()` ohne Tabellen), kein Fehler | Der Katalog lehnt das Auflisten ab (401/403); DuckDB zeigt das als leere Liste und warnt nur in einer interaktiven CLI (`GET …/v1/namespaces returned Forbidden_403`). Die Identität des Profils braucht Rechte zum Auflisten der Namespaces und der Tabellen ihrer Namespaces (Glue: `glue:GetDatabase(s)` und `glue:GetTable(s)` auf Katalog, Datenbank und Tabellen): [Beispiel: AWS Glue auf EKS](#beispiel-aws-glue-auf-eks). |
| Gehärtete Engine: `Permission Error: Cannot access "https://…/v1/namespaces" - file system operations are disabled by configuration` | Die URL des Iceberg-REST-Katalogs fehlt in `allowed_directories` ([Beispiel: anderer REST-Katalog](#beispiel-anderer-rest-katalog)). |
| `quackmux: could not provide an engine: engine failed: engine quack-…: engine container terminated: Error (exit code 1): the init SQL failed (DuckDB exit status 1); DuckDB's error is in the engine log` | Der Start der Engine ist gescheitert, und die Meldung nennt den Schritt: `the init SQL` (`settings` und `initSQL` des Profils, mit `catalogViews` auch die Makros vor dem `initSQL` und die Wahl der Autorisierungsfunktion danach, siehe die Zeilen zu `catalogViews` oben; dazu `QUACKMUX_INIT_SQL_FILE`), `the post-start SQL` (`postStartSQL`), `starting the Quack server` oder `opening the database or loading the quack extension` (`database`, Image). DuckDBs eigene Fehlermeldung steht nur im Log der Engine, weil sie das SQL zitieren kann: `kubectl -n quackmux logs <engine-pod>` (der Name steht in der Meldung und im Gateway-Log `engine failed`). Der Pod bleibt `engine.failedRetention` lang stehen (Standard 10 Minuten). Häufige Gründe: eine Extension, die das Image nicht enthält (`Extension "…" not found`, [Weitere Extensions](../../images/engine/README.md#weitere-extensions)), fehlende Rechte oder Credentials (Zeilen unten), ein Tippfehler im SQL. Das nächste `ATTACH` startet eine neue Engine und scheitert genauso, bis das Profil korrigiert ist. |
| Engine startet nicht, Log: ``Invalid Configuration Error: Secret Validation Failure: during `generate` using the following: … Credential Chain: 'web_identity'`` oder `Chain value 'container' requires container credentials to be available …` | `CREATE SECRET … PROVIDER credential_chain` im `initSQL` bekommt keine Credentials. IRSA: Annotation `eks.amazonaws.com/role-arn` am ServiceAccount des Profils (`serviceAccountName`), Vertrauensrichtlinie der Rolle, `AWS_REGION` im Pod, Egress zu `sts.<region>.amazonaws.com:443`. Pod Identity: Zuordnung zum ServiceAccount, Agent unter `169.254.170.23:80` erreichbar. |
| Engine gehärtet; Glue- oder S3-Zugriffe gehen anfangs und scheitern nach etwa einer Stunde mit 403 | Das `initSQL` nutzt `PROVIDER credential_chain`, und die Härtung (`enable_external_access = false`) verhindert, dass DuckDB die abgelaufenen Credentials erneuert (`quackmux validate` warnt). Profil nicht härten ([Stolpersteine](#stolpersteine)). |
| `Permission Error: The credential_chain provider cannot be used when external access is disabled (enable_external_access)` | Ein `CREATE SECRET … PROVIDER credential_chain` lief nach `SET enable_external_access = false`, etwa im `postStartSQL` hinter der Härtung oder in einer Session einer gehärteten Engine. Das Secret gehört ins `initSQL`, und das Profil sollte nicht gehärtet sein, sonst scheitern Zugriffe, sobald die Credentials ablaufen ([Stolpersteine](#stolpersteine)). |
| Gateway-Log: `engine reset failed, terminating it` | Das Zurücksetzen einer Engine mit `resetOnIdle` ist gescheitert; `err` nennt den Grund (Engine nicht erreichbar, `detach "…": …` etwa vom Autorisierungs-Makro abgelehnt, `databases the engine started with are gone: …`, `still attached after DETACH: …`). Die Engine endet, das nächste `ATTACH` bekommt eine neue. Metrik `quackmux_engine_resets_total{result="failed"}`. |
| Gateway-Log: `terminating idle engine: the databases it started with are unknown` | Die Engine hat keine Annotation `quackmux.io/baseline-databases`, meist weil sie vor dem Einschalten von `resetOnIdle` startete. Sie endet, sobald sie nach `engine.recoveryGrace` ohne Session ist; neue Engines haben die Annotation. |
| Client-Fehler `the engine was reset since the session was opened (resetOnIdle)` nach einem Gateway-Neustart | Der Client kam erst zurück, nachdem das neue Gateway seine Engine zurückgesetzt hatte (nach `engine.recoveryGrace`); was die Session angehängt hatte, kann fehlen. `DETACH` und erneutes `ATTACH` im Client. Bei `engine … is being reset, try again shortly` genügt ein neuer Versuch. |
| Engine mit `resetOnIdle` startet nicht, Meldung `startup timeout after …: reset: listing the databases of the new engine failed (resetOnIdle): …` | Das Gateway konnte die Datenbanken der neuen Engine bis zum Ende von `startupTimeout` nicht listen. Der letzte Fehler steht hinter dem Doppelpunkt: Ein eigenes Autorisierungs-Makro lehnt `SELECT database_name FROM duckdb_databases()` ab, das `postStartSQL` härtet die Engine nicht (`quackmux_authorize: the engine is not hardened yet`), oder die Engine war nicht erreichbar. |
| `quackmux: could not provide an engine: engine limit reached …` | `limits.maxEngines`, `maxEnginesPerUser` oder `maxStartingEngines` erreicht, oder die Grenzen der Größe (`profiles.<name>.maxEngines`, `maxEnginesPerUser`; die Meldung nennt das Feld, [Grenzen pro Größe](#grenzen-pro-größe)); `GET /api/v1/engines` zeigt, wer sie belegt. |
| `quackmux: not permitted: …` | Share-Level, Profil, Subdomain oder Gruppe sind für den Benutzer nicht erlaubt (`allowedShareLevels`, `allowedUsers`, `allowedGroups`, `allowedSubdomains`, `overrides`). |
| `quackmux: could not provide an engine: … the previous engine of this key still holds its data volume …` | Persistentes Profil: Die vorige Engine des Schlüssels läuft noch aus (Drain) oder ihr Pod hängt in `Terminating` (Node ausgefallen, siehe [Persistente Daten](#persistente-daten)); `GET /api/v1/engines` zeigt sie. Mit `(engine pod … exists …)` gibt es einen Pod des Schlüssels, den das Gateway nicht kennt: `kubectl get pods -l quackmux.io/key-hash=<hash>`. Ist sein Token-Secret lesbar, übernimmt das Gateway ihn nach wenigen Sekunden. |
| `quackmux: could not provide an engine: this gateway is handing over to another gateway or shutting down; the connection was not opened, try again shortly` | Das `ATTACH` erreichte ein Gateway, das gerade herunterfährt, seine Lease abgibt oder (nach einem Einfrieren) verloren hat, während es noch auf den Start der Engine wartete oder bevor es sie starten durfte. Es startet dann keine Engine mehr; eine schon startende übernimmt der nächste Leader, außer einer Engine mit `share_level=connection`, die dieser Handshake selbst gestartet oder aus dem Warm-Pool genommen hat: Die beendet es (`quackmux_engines_terminated_total{reason="handover"}`), und der nächste Leader startet für den weitergeleiteten Handshake eine eigene. Mit HA leitet es das `ATTACH` an den nächsten Leader weiter, der die startende Engine findet (bei `share_level=connection` eine eigene startet); die Meldung kommt nur, wenn das binnen `ha.handoverTimeout` nicht gelang. Wiederholen. Metrik `quackmux_connect_failures_total{reason="not_ready"}`. |
| `launch failed: … refusing to mount a claim that does not belong to the engine key` | Unter dem Namen liegt ein fremder Claim (andere Labels oder anderes `quackmux.io/key`). Das Gateway überschreibt ihn nie; prüfen und gegebenenfalls löschen. |
| `launch failed: data volume claim … is being deleted` | Der Claim wird gerade gelöscht; ist er weg, legt das nächste `ATTACH` ein neues, leeres Volume an. |
| `launch failed: create data volume claim …: … exceeded quota` | ResourceQuota des Namespace erschöpft (`count/persistentvolumeclaims`, `requests.storage`). |
| Engine-Pod bleibt `Pending`, sein Claim ebenfalls | Provisioner oder StorageClass (`kubectl describe pvc <name>`); ohne Default-StorageClass `persistence.storageClassName` setzen. Die Zeit zählt gegen `startupTimeout`. Ein bestehender Claim behält StorageClass und Access-Mode: nach der Korrektur des Profils Engine beenden und den (nie gebundenen, also leeren) Claim löschen, `DELETE /api/v1/volumes/{name}`. |
| `DELETE /api/v1/volumes/…` antwortet 409 `… pod … mounts it` oder `… engine pod … of its key exists` | Ein Pod nutzt den Claim, auch einer, den das Gateway nicht kennt (Debug- oder Backup-Pod, eine Engine eines anderen Gateway-Prozesses). Den Pod beenden, dann erneut. |
| `GET` oder `DELETE /api/v1/volumes…` antwortet 503 | Diese Replika ist nicht der Leader oder kennt ihre Engines noch nicht. Port-Forward auf den Leader (`holderIdentity` der Lease) oder kurz warten. |
| Engine-Pod bleibt `Pending`: `… PersistentVolumeClaim with ReadWriteOncePod access mode already in-use by another pod` | Ein anderer Pod nutzt den Claim, etwa ein Debug-Pod: `kubectl get pods -l quackmux.io/key-hash=<hash>` und `kubectl describe pvc <name>`. |
| Engine scheitert mit `Could not set lock on file "/data/engine.duckdb"` | Ein zweiter Prozess hält die Datei (nur mit `ReadWriteOnce`, einem fremden Pod oder einem PVC im `podTemplate` möglich). |
| `Authorization callback failed: … quackmux_authorize: not allowed on this engine: "…"` | Das Makro einer gehärteten Engine lehnt die Anfrage ab; in Anführungszeichen steht, woran ([Gehärtete geteilte Engines](#gehärtete-geteilte-engines)). Ein Fehlalarm (das Wort steht nur in einem String, Kommentar oder Filterwert) lässt sich umformulieren. |
| `… quackmux_authorize: the engine is not hardened yet …; try again` | Die Engine führt ihr `postStartSQL` noch aus, oder es setzt nicht beide Einstellungen. Fehlt im Log der Engine `ran the post-start SQL`, kennt ihr Image `QUACKMUX_POST_START_SQL` nicht (älteres oder eigenes Image). |
| `… quackmux_authorize does not exist` | Das `.read` des Makros steht im `initSQL` nach einem `USE`; es gehört davor. |
| Gehärtete Engine: `Permission Error: Cannot access file "…" - file system operations are disabled by configuration` | Pfad oder URL fehlt in `allowed_paths` bzw. `allowed_directories`, gesetzt im `postStartSQL` vor `enable_external_access = false`; auch Views aus dem `initSQL` brauchen den Eintrag. |
| Gehärtete Engine: `Permission Error: Cannot read a CA certificate bundle: …` | HTTPS oder S3: `SET allowed_paths = ['/etc/ssl/certs/ca-certificates.crt'];` ins `postStartSQL` vor `enable_external_access = false`. |
| Gehärtete Engine: `Loading external extensions is disabled through configuration` oder `Extension Autoloading Error: …` | Extensions im `initSQL` laden (`LOAD spatial;`); nach dem `postStartSQL` lädt DuckDB keine mehr. |
