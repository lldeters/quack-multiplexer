# TLS für den Quack-Port

Ohne `server.tls` spricht das Gateway auf dem Quack-Port Plain HTTP. DuckDB-Clients erwarten für jeden Host außer
`localhost` HTTPS und brauchen dann `DISABLE_SSL true`; Tokens und Daten gehen im Klartext über das Netz. Mit
`server.tls` spricht der Port nur noch HTTPS (ab TLS 1.2), und die Clients verbinden sich ohne `DISABLE_SSL`; was
das für Port-Forwards und Clients im Cluster heißt, steht [unten](#was-sich-für-bestehende-clients-ändert).

Dem Zertifikat des Gateways vertraut ein Client auf einem von zwei Wegen:

| | CA-Prüfung (Default) | Pinning mit `ssl_fingerprint` |
|---|---|---|
| Vertrauen | CA-Bundle des Systems oder `SET GLOBAL ca_cert_file` | nur der SHA-256-Fingerprint des Zertifikats |
| Hostname und Ablaufdatum | geprüft | nicht geprüft |
| HTTP im Client | httpfs (curl) | eigener HTTP-Client der quack-Extension, ohne httpfs |
| Optionen per `EXTRA_HTTP_HEADERS` | ja | nein, nur im Token |
| Timeout pro Request | 24 h | `http_timeout` (Default 30 s), ohne httpfs 300 s |
| neues Zertifikat | unbemerkt, solange es dieselbe CA ausstellt | jeder Client braucht den neuen Fingerprint |

Wo es geht, ist die CA-Prüfung die bessere Wahl, auch mit einer eigenen CA oder einem selbstsignierten Zertifikat
(`ca_cert_file`, siehe unten). Pinning passt, wenn sich die Clients ein Zertifikat nicht als CA hinterlegen
können oder sollen; dann gelten die Einschränkungen [unten](#was-sich-mit-pinning-ändert).

Das Verhalten der Clients ist gegen DuckDB 2.0.0 (quack `f96420ed46`) mit einem selbstsignierten Zertifikat
geprüft. Szenario l des Compose-Tests ([test/e2e](../test/e2e/README.md#szenarien)) prüft das meiste davon bei
jedem Lauf; die Timeouts ohne httpfs und über 30 s nicht.

## Gateway

```yaml
server:
  tls:
    certFile: /etc/quackmux/tls/tls.crt
    keyFile: /etc/quackmux/tls/tls.key
```

* PEM-Dateien: das Zertifikat (bei einer Kette das Serverzertifikat zuerst) und der unverschlüsselte Schlüssel.
* Das Gateway liest beide nur beim Start. Ein neues Zertifikat gilt erst nach einem Neustart
  (`kubectl -n quackmux rollout restart deployment/quackmux`), dann aber sofort für alle Clients.
* Mit `overlays/ha` mounten alle Replikas dasselbe Secret. Nach einem Wechsel alle neu starten; bis dahin antwortet
  je nach Leader das alte oder das neue Zertifikat.
* Mit HA leiten die Replikas Requests per HTTPS an die Pod-IP des Leaders weiter. Sie prüfen dabei weder CA noch
  Hostnamen, sondern verlangen, dass die Gegenseite dasselbe Zertifikat ausliefert wie sie selbst: das beim Start
  geladene oder das, das gerade in ihrer Zertifikatsdatei steht. Beim Neustart nach einem Wechsel übergibt der
  alte Leader deshalb nur ohne Fehler, wenn das Kubelet das Secret in seinem Pod schon aktualisiert hat (etwa eine
  Minute, mit `subPath` nie): den Neustart erst danach auslösen.
* Kubernetes: Secret und Volume-Patch stehen in [deploy/kubernetes/README.md](../deploy/kubernetes/README.md#von-außen-l4-load-balancer).
  Terminiert stattdessen ein L4-Load-Balancer TLS, sehen die Clients sein Zertifikat; ein Pin gilt dann diesem.

Ein selbstsigniertes Zertifikat (OpenSSL 1.1.1 oder neuer). Ins `subjectAltName` gehört jeder Name, unter dem
Clients mit CA-Prüfung das Gateway ansprechen: der externe Name, im Cluster der des Service und für einen
Port-Forward `localhost`. Gepinnte Clients prüfen den Namen nicht.

```sh
openssl req -x509 -newkey ec -pkeyopt ec_paramgen_curve:prime256v1 -nodes -days 730 \
  -subj '/CN=quackmux.example.com' \
  -addext 'subjectAltName=DNS:quackmux.example.com,DNS:quackmux.quackmux.svc.cluster.local,DNS:localhost' \
  -keyout tls.key -out tls.crt
kubectl -n quackmux create secret tls quackmux-tls --cert=tls.crt --key=tls.key
```

### Was sich für bestehende Clients ändert

Mit `server.tls` nimmt der Port keine HTTP-Requests mehr an; wer weiter HTTP spricht, bekommt `Bad Request`:

* **Clients mit `DISABLE_SSL true`**, etwa die im Cluster aus
  [deploy/kubernetes/README.md](../deploy/kubernetes/README.md#im-cluster): Die Option entfällt. Der Name, den sie
  im `ATTACH` verwenden (`quackmux.quackmux.svc.cluster.local`), muss dann im Zertifikat stehen, oder sie pinnen es.
* **`localhost`, `127.0.0.1` und `::1`**, also auch ein Port-Forward: Diese Hosts spricht der Client von sich aus
  per HTTP an. Mit einem Pin (im Secret oder im `ATTACH`) nimmt er HTTPS; mit CA-Prüfung braucht er
  `ATTACH 'quack:localhost:9494' AS lake (DISABLE_SSL false)` und `DNS:localhost` im Zertifikat.

## Clients mit CA-Prüfung

```sql
CREATE SECRET (TYPE quack, TOKEN 'mein-token', SCOPE 'quack:quackmux.example.com:9494');
ATTACH 'quack:quackmux.example.com:9494' AS lake;
```

Für ein Zertifikat, das keine öffentliche CA ausgestellt hat, braucht der Client vorher das CA-Zertifikat, bei
einem selbstsignierten das Zertifikat selbst:

```sql
SET GLOBAL ca_cert_file = '/pfad/zu/ca.crt';
```

* **Nur mit `GLOBAL`.** Ein `SET ca_cert_file` ohne `GLOBAL` gilt nur für die Requests, die der Client im Kontext
  der Sitzung schickt: das `ATTACH` und Queries mit kleinen Ergebnissen. Größere Ergebnisse holt er parallel über
  weitere Verbindungen ab, die nur die globalen Einstellungen lesen. Die Query scheitert dann mit `SSL peer
  certificate or SSH remote key was not OK`, danach auch jede weitere Query dieses Attachments.
* **Die Datei ersetzt das CA-Bundle des Systems**, für jeden HTTPS-Request von httpfs im Client-Prozess, auch für
  S3 und `https://`-Dateien. Liest der Client auch von dort, gehören beide in die Datei, etwa
  `cat /etc/ssl/certs/ca-certificates.crt ca.crt > bundle.crt` (der Pfad des System-Bundles hängt von der
  Distribution ab).
* Der Host im `ATTACH` muss im Zertifikat stehen (`subjectAltName`). Sonst und ohne passende CA scheitert das
  `ATTACH` mit `SSL peer certificate or SSH remote key was not OK`.
* Optionen per `EXTRA_HTTP_HEADERS` funktionieren auf diesem Weg wie ohne TLS.

## Clients mit `ssl_fingerprint`

### Fingerprint ermitteln

Aus der Zertifikatsdatei, aus dem Secret im Cluster oder vom laufenden Gateway (zeigt, was die Clients sehen):

```sh
openssl x509 -in tls.crt -noout -fingerprint -sha256 | cut -d= -f2

kubectl -n quackmux get secret quackmux-tls -o jsonpath='{.data.tls\.crt}' | base64 -d |
  openssl x509 -noout -fingerprint -sha256 | cut -d= -f2

openssl s_client -connect quackmux.example.com:9494 -servername quackmux.example.com </dev/null 2>/dev/null |
  openssl x509 -noout -fingerprint -sha256 | cut -d= -f2
```

Das Ergebnis hat die Form `F8:C0:31:…:BB:7D` (64 Hex-Ziffern). DuckDB nimmt die Ziffern mit oder ohne
Doppelpunkte oder Leerzeichen, in beliebiger Schreibweise und optional mit dem Präfix `sha256:`. Die ganze
Ausgabezeile von `openssl` (`sha256 Fingerprint=…`) lehnt es ab, deshalb das `cut`.

### Pin setzen

Im Secret, dann gilt der Pin für jedes `ATTACH` auf den Scope:

```sql
CREATE SECRET quackmux (TYPE quack, TOKEN 'mein-token', SSL_FINGERPRINT 'F8:C0:31:…:BB:7D',
                        SCOPE 'quack:quackmux.example.com:9494');
ATTACH 'quack:quackmux.example.com:9494' AS lake;
```

oder als Option des `ATTACH`, die einen Pin im Secret ersetzt:

```sql
ATTACH 'quack:quackmux.example.com:9494' AS lake (SSL_FINGERPRINT 'sha256:f8c031…bb7d');
```

Ein Pin schaltet HTTPS ein. Steht er im `ATTACH` oder in einem dort mit `SECRET` genannten Secret, lehnt DuckDB
`DISABLE_SSL true` ab; kommt er aus einem Secret, das DuckDB über seinen `SCOPE` findet, gilt er, und DuckDB
übergeht `DISABLE_SSL` ohne Meldung.

### Was sich mit Pinning ändert

* **Nur der Fingerprint zählt.** Der Client prüft weder CA noch Hostnamen noch Ablaufdatum; auch ein
  abgelaufenes Zertifikat nimmt er an. Wer den Schlüssel hat, kann sich als Gateway ausgeben, bis die Clients
  einen neuen Pin haben.
* **Kein httpfs.** Der Client spricht mit einem eigenen HTTP-Client der quack-Extension und lädt httpfs dafür
  nicht.
* **Keine `EXTRA_HTTP_HEADERS`.** Dieser Client sendet keine Zusatz-Header; `X-Quackmux-*`-Header im Secret
  ignoriert er ohne Meldung, und die Session landet auf den Defaults. Optionen gehören in den Token:
  `TOKEN 'mein-token?subdomain=bi&share_level=connection'`.
* **Kurze Timeouts.** Jeder Request wartet höchstens `http_timeout` Sekunden (Default 30), sobald im
  Client-Prozess httpfs geladen ist (etwa für S3, durch `LOAD httpfs` oder eine httpfs-Einstellung), sonst 300 s.
  Lange warten aber gerade die Quack-Requests: das `ATTACH`, während das Gateway eine Engine startet
  (`CONNECTION` ohne Warm-Pool, die erste Session eines Engine-Schlüssels; bis `engine.startupTimeout`), und eine
  Query, bis die Engine die ersten oder nächsten Zeilen hat (eine Aggregation liefert erst am Ende). Mit HA kann
  ein Leader-Wechsel bis zu `ha.handoverTimeout` (20 s) dazukommen, solange die Replika den Request hält. Dauert es
  länger, meldet der Client `Failed to read connection error for HTTP POST to 'https://…/quack'`. Ohne Pinning
  wartet er bis zu 24 h.
  * Bei einer Query scheitert nur sie; die Session bleibt nutzbar.
  * Beim `ATTACH` entsteht keine Session. Die Engine startet weiter: Ein neues `ATTACH` mit `USER`, `GROUP` oder
    `SERVER` wartet auf sie, eins mit `CONNECTION` startet eine weitere Engine (die erste endet ungenutzt). Dauert
    der Start eines `CONNECTION`-Pods länger als das Timeout, kommt der Client also nie durch, und jeder Versuch
    kostet einen Pod-Start.

  Abhilfe vor dem `ATTACH`:

  ```sql
  SET GLOBAL http_timeout = 86400;
  ```

  Nur `GLOBAL` wirkt: Ein `SET http_timeout` ohne `GLOBAL` gilt für die Sitzung, der gepinnte Client liest aber den
  globalen Wert. Die Einstellung lädt httpfs und gilt auch für dessen eigene Requests (S3, HTTPS) im Prozess. Mit
  ihr wartet ein gepinnter Client auch einen kalten Engine-Start ab; einen Warm-Pool braucht er dafür nicht.
* **Zertifikatswechsel.** Jeder Client braucht den neuen Fingerprint, sobald das Gateway das neue Zertifikat
  ausliefert, also mit dem nächsten Neustart, auch einem ungeplanten (Rollout, Failover, Node-Ausfall). Ein
  automatisch erneuertes Zertifikat (cert-manager) passt deshalb schlecht zum Pinning: besser ein langlebiges
  selbstsigniertes Zertifikat, dessen Wechsel man mit den Clients abstimmt.

## Fehlermeldungen

| Meldung des Clients | Ursache |
|---|---|
| `IO Error: Failed to send message: the certificate presented by https://…:9494 does not match the pinned ssl_fingerprint` | falscher Pin, oder das Gateway liefert ein neues Zertifikat |
| `Invalid Input Error: Invalid SSL fingerprint "…": expected the SHA-256 fingerprint of the server certificate as hex digits, optionally separated by colons` | Pin im falschen Format, etwa die ganze `openssl`-Zeile |
| `Invalid Input Error: ssl_fingerprint pins the server's TLS certificate and cannot be combined with disable_ssl` | Pin im `ATTACH` und `DISABLE_SSL true` |
| `IO Error: Failed to send message: Failed to read connection error for HTTP POST to 'https://…:9494/quack'` | gepinnter Client: Request dauerte länger als sein Timeout |
| `IO Error: Failed to send message: IO Error: SSL peer certificate or SSH remote key was not OK error for HTTP POST to 'https://…:9494/quack'` | ohne Pin: Zertifikat nicht vertrauenswürdig oder Hostname nicht im Zertifikat. Scheitern nur Queries mit größeren Ergebnissen (und danach alle des Attachments), steht `ca_cert_file` ohne `GLOBAL` im `SET` |
| `IO Error: Failed to send message: Bad Request` | Der Client spricht HTTP mit einem Gateway mit `server.tls`: `DISABLE_SSL true`, oder `localhost` bzw. `127.0.0.1` (Port-Forward) ohne Pin und ohne `DISABLE_SSL false` |
