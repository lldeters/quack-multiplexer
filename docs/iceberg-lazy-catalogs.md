# Lazy angehängte Iceberg-Kataloge auf geteilten Engines: Optionen und Empfehlung

> Stand 2026-12-11. Antwort auf die Problembeschreibung zu [Issue #15](https://github.com/lldeters/quack-multiplexer/issues/15),
> Aufgabe 1. Grundlage sind der Quellcode von duckdb-quack (`f96420ed46` in DuckDB 2.0.0, `3bc63c01f8` in 2.0.1,
> `main` bei `a8b97ef`) und duckdb-iceberg (`4c0c0874` in 2.0.0) sowie Versuche im Labor (Anhang): eine Engine mit
> DuckDB 2.0.0, Clients 2.0.0 und 2.0.1, ein lokaler Iceberg-REST-Katalog (`apache/iceberg-rest-fixture`) und
> S3-kompatibler Speicher (moto). Was hier „gemessen“ heißt, lief in diesem Labor. Absolute Zeiten lassen sich nicht
> auf Glue übertragen, Zahl und Art der REST-Aufrufe schon.
>
> **Umgesetzt:** Option G ist als Profiloption `catalogViews` umgesetzt, mit Drift-Wächter (5.2 bis 5.4).
> Bedienung: [deploy/kubernetes/README.md, „Ungelöste Tabellen als Views“](../deploy/kubernetes/README.md#ungelöste-tabellen-als-views-catalogviews).

## Kurzfassung

- **Empfehlung (kurzfristig): Option G, ungelöste Tabellen als Views.** Die Autorisierungsfunktion der Engine
  erkennt die Katalogabfrage des Quack-Clients. Tabellen mit der Platzhalterspalte `UNKNOWN` liefert sie dem Client
  als Views statt als Tabellen. Views bindet der Client nicht lokal. Er fragt sie erst bei Gebrauch auf der Engine
  ab, und dort löst DuckDB die Tabelle lazy auf.
  - **Gemessen:** Paralleles und späteres Quack-`ATTACH` gelingen mit Client 2.0.0 und 2.0.1, auch mit nicht
    ladbaren Tabellen. Auch die Session, die den Katalog selbst angehängt hat, arbeitet weiter. Filter und Aggregate
    gehen weiterhin vollständig an die Engine.
  - **Aufwand und Kosten:** `catalogViews: true` im Profil, kein eager, keine zusätzlichen Rechte, kein
    zusätzlicher Pod, kein neues Engine-Image. Etwa 0,2 ms pro Query.
- **Empfehlung (langfristig):**
  - Umgesetzt: G als Profiloption `catalogViews`, deren SQL das Gateway ins `initSQL` setzt, mit Prüfungen in
    `validate` und Tests.
  - Umgesetzt: ein Drift-Wächter im Gateway, der Katalogabfragen neuer Client-Versionen meldet, die G nicht erkennt.
  - Ein Feature-Request an duckdb-quack ([Entwurf](upstream/duckdb-quack-unbindable-tables.md)): Der Client soll
    nicht bindbare Tabellen selbst als Remote-Views anlegen. Danach kann G entfallen.
  - `resetOnIdle` (B) bleibt für die Hygiene, F verkleinert den Katalog.
- **Nicht als Lösung empfohlen:** alle Varianten von eager (A, Warm-Pool mit eager, Hintergrund-Auflösung,
  Snapshot). Sie scheitern an Tabellen, die sich nicht laden lassen, und an einem lazy `ATTACH` zur Laufzeit. Der
  Snapshot liest zudem alte Daten.
- **Neue Befunde, die die Bewertung ändern:**
  1. Ein eager `ATTACH` selbst kostet nichts. DuckDB lädt die Tabellen beim ersten Auflisten, also meist beim
     ersten Quack-`ATTACH` eines Clients.
  2. Jedes Quack-`ATTACH` listet den ganzen Katalog neu auf, mit zwei REST-Aufrufen pro Namespace, nacheinander.
     Bei vielen Namespaces wird das teuer, egal welche Option gewählt wird.
  3. Auch die Session, die lazy angehängt hat, scheitert, sobald ihr Client den Katalog neu lädt, etwa nach
     `CREATE TABLE lake.…`. Das trifft auch CONNECTION-Engines (C).

## 1. Befunde

### 1.1 Wie der Quack-Client den Katalog lädt

- **Zwei Katalogabfragen.** Beim `ATTACH` und bei jedem späteren Neuladen schickt der Client zwei Abfragen mit
  `query_uuid {0,0}`: zuerst die Schemas (rekursiv über `duckdb_schemas()`), dann die Tabellen und Views
  (`QuackTableSet::GetLoadQuery`, `src/storage/quack_table.cpp`):

  ```sql
  SELECT schema_oid, sql, 'table'
  FROM duckdb_tables()
  UNION ALL
  SELECT schema_oid, view_name, 'view'
  FROM duckdb_views()
  ```

  Beide Texte sind byte-gleich in `f96420ed46` (DuckDB 2.0.0), `3bc63c01f8` (2.0.1) und `main` (`a8b97ef`, Stand
  2026-12-11).
- **Tabellen bindet der Client.** Er parst die Spalte `sql` und bindet sie (`BindCreateTableInfo`). Scheitert das
  bei einer einzigen Tabelle, bricht das ganze `ATTACH` ab. Typen holt der Client nicht vom Server (`CreateType` ist
  nicht implementiert, die Typsuche im Quack-Katalog liefert nichts). Ein `CREATE TYPE "UNKNOWN"` auf der Engine
  hilft also nicht.
- **Views bindet der Client nicht.** Er legt sie als `FROM quack_query_by_name('<alias>', 'FROM <schema>.<name>')`
  an (`src/storage/quack_view.cpp`). Ausgewertet werden sie erst bei Gebrauch, auf dem Server. Der Client schiebt
  die Abfrage auch über Views ganz zur Engine:
  - gemessen: `SELECT id, c1 FROM lake.lakehouse.ns1.t0 WHERE id = 7` kommt auf der Engine als
    `SELECT id, c1 FROM lakehouse.ns1.t0 WHERE (id = 7)` an;
  - `count(*)` kommt als `SELECT count_star() FROM …` an.
- **Neu geladen wird bei jeder Invalidierung des Katalogs:** nach DDL über qualifizierte Namen
  (`CREATE TABLE lake.…`, `DROP …`) und nach Anweisungen, die als Ganzes zum Server gehen. Anweisungen unter
  `CONNECT` lösen kein Neuladen aus. Ein Neuladen scheitert an ungelösten Tabellen genauso wie ein `ATTACH`.
  - Gemessen: Die Session, die per `CONNECT` lazy angehängt hatte, bekam nach `DISCONNECT` und
    `CREATE TABLE lake.main.x AS …` bei jedem Zugriff auf `lake.…` den Binder-Fehler.
  - Das betrifft auch CONNECTION-Engines.
- **Der Server ruft die Autorisierungsfunktion auf.** Für jedes PREPARE, Katalogabfragen eingeschlossen, ruft er
  `quack_authorization_function(connection_id, query)` auf einer eigenen Verbindung auf (`src/quack_server.cpp`).
  - Gibt sie ein `VARCHAR` zurück, führt der Server dieses SQL statt des empfangenen aus, auf der Verbindung des
    Clients. Das ist in der [Quack-Referenz](https://duckdb.org/docs/2.0/quack/reference#authentication--authorization)
    dokumentiert.
  - Für die eigene Verbindung sieht die Funktion nicht, ob es eine Katalogabfrage ist (`query_uuid` fehlt). Sie
    kennt nur den Text.
  - `quack_active_connections()` zeigt weiter den Originaltext.

### 1.2 Iceberg: lazy, eager und der Platzhalter

- **Platzhalter.** Ungelöste Tabellen bekommen `ColumnDefinition("__", LogicalType::UNKNOWN)`
  (`IcebergTableSet::GetOrCreateDummy`). In `duckdb_tables()` steht dann `CREATE TABLE ns.t(__ UNKNOWN);`.
- **lazy:** Jedes Auflisten fragt die Namespaces ab und je Namespace die Liste der Tabellen und der Views. Neue
  Tabellen erscheinen also sofort, als Platzhalter. Fragt jemand eine Tabelle ab, ist sie danach für die ganze
  Instanz aufgelöst, auch im Listing anderer Verbindungen (gemessen).
- **eager:**
  - Das `ATTACH` selbst dauert 0,00 bis 0,02 s.
  - Erst das erste Auflisten lädt jede Tabelle mit einem LoadTable-Aufruf, höchstens 8 gleichzeitig
    (`min(8, threads + async_threads)`; `async_threads` ist per Default 16, also gilt das auch bei `threads = 2`).
  - Danach hält die Instanz die geladenen Tabellen. Weitere Listings kosten nur noch die Listen-Aufrufe und je
    einen LoadTable für neue Tabellen.
  - Vorwärmen im `initSQL` (`SELECT count(*) FROM duckdb_tables();` nach dem `ATTACH`) verschiebt die Last in den
    Start der Engine.
- **Nicht ladbare Tabellen** (404, 403, fehlende oder kaputte Metadaten) bekommen den Platzhalter auch unter eager.
  Gemessen mit gelöschter Metadaten-Datei. DuckDB versucht sie bei jedem Listing erneut zu laden.
- **Veraltete Definitionen.** Das Listing zeigt für eine einmal geladene Tabelle die alte Definition, bis eine
  Abfrage sie neu lädt. Abfragen selbst lesen immer den aktuellen Stand.
  - Gemessen: Ein zweiter Schreiber fügt eine Spalte hinzu. Das Listing zeigt sie nicht, `SELECT *` liefert sie,
    danach zeigt auch das Listing sie.
  - Ein Client, der eine solche Tabelle gebunden hat, kennt neue Spalten erst nach einem Neuladen.

### 1.3 Kosten eines Quack-`ATTACH`

Gemessen auf 4 Kernen mit 22 bis 23 Namespaces und 1006 bis 2020 Tabellen zu je 4 bis 10 Spalten. Der Test-Katalog braucht
etwa 45 ms pro Listen-Aufruf.

| Messung | Ergebnis |
|---|---|
| `ATTACH … TABLE_RESOLUTION 'eager'`, nur die Anweisung | 0,00–0,02 s, ein REST-Aufruf (`/v1/config`) |
| erstes Auflisten unter eager, 1006 Tabellen | 9,3 s: 23 Listen-Aufrufe und 1006 LoadTable |
| dasselbe mit 20 ms zusätzlicher Latenz pro REST-Aufruf | 12,8 s, also +3,5 s statt der +20 s eines seriellen Ladens |
| jedes weitere Auflisten (lazy oder eager) | 1,1 s, 23 Listen-Aufrufe; mit +20 ms Latenz 1,5 s, die Listen-Aufrufe laufen also nacheinander |
| erstes Quack-`ATTACH` auf eine Engine mit eager ohne Vorwärmen | 10,1 s, das `ATTACH` trägt das Laden |
| Engine-Start mit eager und Vorwärmen, danach Quack-`ATTACH` | Start 9,2 s, `ATTACH` 2,3 s |
| Quack-`ATTACH` mit lazy und G, 1008 Tabellen als Views | 2,2 s, 48 REST-Aufrufe bei 23 Namespaces: zweimal die Namespaces, je Namespace die Tabellen- und die View-Liste |
| Quack-`ATTACH` mit eager, vorgewärmt, und G | 2,3–2,4 s; dazu ein LoadTable je neuer und je nicht ladbarer Tabelle |
| Quack-`ATTACH` mit G, zwei lazy Kataloge, 2020 Views | 4,4 s mit Client 2.0.0 und 2.0.1 |
| Engine-Start mit G und lazy `ATTACH` im `initSQL` | 0,28 s |
| Autorisierungsmakro pro PREPARE | nur Rückgabe des Textes: 0,45 ms; G: 0,64 ms; gehärtet (`quackmux_authorize`): 2,5–2,8 ms; gehärtet und G: 2,7–3,0 ms |

Daraus folgt:

- **Jedes Quack-`ATTACH` kostet etwa `(2 · Namespaces + 2) · Latenz`.** Das gilt bei jedem Neuladen des Katalogs
  und bei jeder Option, die einen Iceberg-Katalog auf der Engine angehängt lässt. Übertragung und Bindung von 1000
  Tabellendefinitionen fallen daneben nicht ins Gewicht.
- **Für eager gilt etwa `Tabellen · Latenz(LoadTable) / 8`.** Die 3 Minuten von außerhalb der Region entsprächen
  bei 200 ms pro LoadTable etwa 7000 Tabellen. In der Region sinkt die Latenz. Glue liest aber auch dort für jeden
  LoadTable die Metadaten-Datei aus S3. Ein Faktor von mehr als 3 ist deshalb nicht zu erwarten (Schätzung, siehe
  [Messungen](#7-vor-der-entscheidung-messen)).

### 1.4 Verworfene Kniffe

- **`CREATE TYPE "UNKNOWN"` auf der Engine:** Der Client übernimmt keine Typen vom Server, und eingebaute Typen
  lassen sich nicht überschreiben.
- **Ein Makro `duckdb_tables()` in `main`, das das eingebaute verdeckt:**
  - Es wirkt nur, solange der Suchpfad der Verbindung `main` der Default-Datenbank enthält. Nach einem `USE`
    verwendet DuckDB wieder das eingebaute (gemessen). Eine Session unter `CONNECT` mit `USE lakehouse` bekäme beim
    nächsten Neuladen wieder den Fehler.
  - Außerdem ändert es `duckdb_tables()` für alle Sessions.
  - G ersetzt dagegen nur die erkannte Katalogabfrage und spricht die eingebauten Funktionen voll qualifiziert an
    (`system.main.duckdb_tables()`).
- **Makros, die auf noch fehlende Makros verweisen:** DuckDB 2.0 bindet Makro-Rümpfe schon beim `CREATE MACRO`.
  Die gehärtete Variante von G muss deshalb nach `authorize.sql` angelegt werden (Abschnitt 5).

## 2. Optionen im Überblick

Abkürzungen der Spalten:

- **par.:** parallele Sessions.
- **nach.:** spätere Sessions.
- **fremd:** Tabellen, die sich nicht laden lassen.
- **Laufzeit:** ein lazy `ATTACH` einer Session zur Laufzeit.
- **eig. Reload:** die Session, die angehängt hat, lädt ihren Katalog neu.

| # | Option | Ort | par. | nach. | fremd | Laufzeit | eig. Reload | Interna | Aufwand | Urteil |
|---|---|---|---|---|---|---|---|---|---|---|
| A | eager im `initSQL` (mit Vorwärmen) | Profil | ja | ja | **nein** | **nein** | ja | gering | Konfig. | nur mit G sinnvoll |
| B | `resetOnIdle` (seit 0.2.0) | Gateway | **nein** | ja | ja | ja (nach Leerlauf) | **nein** | gering | vorhanden | behalten, Hygiene |
| C | CONNECTION-Engines | Profil | ja | ja | ja | ja | **nein** | keine | Konfig. | Notlösung, teuer |
| D | lazy `ATTACH` ablehnen | Gateway/Makro | – | – | – | verhindert | – | Text | klein | nur Hinweis |
| E | Antworten im Gateway filtern | Gateway | ja | ja | ja | ja | ja | **hoch** | groß | verworfen |
| E′ | Katalog-Request im Gateway umschreiben | Gateway | ja | ja | ja | ja | ja | Client-SQL | mittel | Alternative zu G |
| F | Katalog per Rechten einschränken | Cloud | – | – | ja | – | – | keine | Doku vorhanden | ergänzen |
| **G** | **ungelöste Tabellen als Views** (Autorisierungsfunktion) | Engine | **ja** | **ja** | **ja** | **ja** | **ja** | Client-SQL | **Konfig.**, später klein | **empfohlen** |
| H | Quarantäne: Engine nach Fremd-`ATTACH` nicht mehr vergeben | Gateway | ja | ja | ja | ja | **nein** | gering | groß | Reserve |
| 1 | Warm-Pool mit eager, auch USER/GROUP | Gateway | wie A | wie A | **nein** | **nein** | ja | gering | mittel | nur gegen Startzeit |
| 2 | Hintergrund-Auflösung, `ATTACH` zurückhalten | Gateway/Engine | ja | ja | **nein** | **nein** | ja | mittel | groß | verworfen |
| 3 | geteilter Metadaten-Snapshot | Job | ja | ja | ja | **nein** | ja | mittel | groß | verworfen |
| 4 | Katalogabfrage umschreiben: ausblenden oder eigenes Schema | Engine | ja | ja | ja | ja | ja | Client-SQL | klein | aufgegangen in G |
| 5 | gezielte Auflösung bei Bedarf | Gateway | – | – | – | – | – | – | – | gibt es nicht |
| 6 | Kataloge pro Session isolieren | DuckDB | – | – | – | – | – | – | – | gibt es nicht |
| 7 | Upstream (duckdb-quack, duckdb-iceberg) | Upstream | ja | ja | ja | ja | ja | – | FR | parallel anstoßen |

## 3. Die Optionen im Einzelnen

Je Option: wie sie funktioniert und welche Komponenten sie berührt, wovon sie in DuckDB abhängt, was sie für Start,
Quack-`ATTACH` und erste Abfrage bedeutet, welche Risiken sie hat und wie groß der Aufwand ist.

### A. eager im `initSQL` des Profils

- **Funktion:** `ATTACH … (TYPE iceberg, …, TABLE_RESOLUTION 'eager')` im `initSQL`. Damit der Start die Last trägt
  und nicht das erste Quack-`ATTACH`, folgt `SELECT count(*) FROM duckdb_tables();`. Dazu ein eigener
  `startupTimeout`, denn der Default von 180 s reicht bei 3 Minuten nicht.
- **Interna:** Die Option ist dokumentiert. Wann geladen wird (beim Auflisten, nicht beim `ATTACH`), ist Verhalten
  der Extension und keine zugesicherte Schnittstelle.
- **Start, `ATTACH`, erste Abfrage:**
  - Start: gemessen 9,2 s für 1006 Tabellen, real etwa die eager-Dauer. Ohne Vorwärmen wartet stattdessen das
    erste Quack-`ATTACH` so lange (gemessen 10,1 s). Mit `ssl_fingerprint` bricht der Client dabei nach dem
    globalen `http_timeout` ab, per Default nach 30 s ([TLS](tls.md)).
  - Danach dauert jedes `ATTACH` so lange wie die Listen-Aufrufe.
  - Die erste Abfrage wird nicht schneller.
- **Risiken:**
  - Eine einzige nicht ladbare Tabelle lässt jedes Quack-`ATTACH` wieder scheitern (gemessen); DuckDB versucht sie
    zudem bei jedem Listing erneut zu laden.
  - Ein lazy `ATTACH` einer Session zur Laufzeit macht es wieder kaputt.
  - Geänderte Schemas sieht der Client erst nach einer Abfrage auf der Engine und einem Neuladen.
  - USER-Engines starten nach jedem Leerlauf wieder mit voller Ladezeit, und der Pod ist in dieser Zeit
    reserviert.
- **Aufwand:** Konfiguration.
- **Urteil:** Allein nicht tragfähig. Zusammen mit G nur dann eine Überlegung wert, wenn GUI-Werkzeuge echte Spalten
  im Katalog brauchen, siehe 4.3.

### B. Zurücksetzen im Leerlauf (`resetOnIdle`, seit 0.2.0)

- **Funktion:** Hat die Engine keine Session mehr, löst das Gateway über eine Kontrollverbindung alles, was nicht
  zum Ausgangsstand gehört (`internal/engine/reset.go`). Der Ausgangsstand liegt als Pod-Annotation vor und übersteht
  so Neustarts und HA-Übernahmen.
- **Interna:** nur `duckdb_databases()` und `DETACH`.
- **Wirkung:** Hilft nicht bei parallelen Sessions und nicht beim Neuladen der eigenen Session.
- **Urteil:** Bleibt sinnvoll, unabhängig von G. Es räumt Kataloge weg, die niemand mehr nutzt, und spart so Listen-
  Aufrufe bei jedem Quack-`ATTACH`. Secrets löst es nicht (bekannte Grenze).

### C. CONNECTION-Engines

- **Funktion:** `allowedShareLevels: [CONNECTION]` im Profil, bei Bedarf mit `warmPool`.
- **Start, `ATTACH`:** Jede Session wartet auf einen Engine-Start (einige Sekunden). Der Warm-Pool verbirgt das,
  reserviert dafür aber Ressourcen.
- **Risiken:**
  - Kein geteilter Zustand zwischen den Sessions eines Benutzers.
  - Mehr Pods, `maxEnginesPerUser` ist schnell erreicht.
  - Die Session, die lazy angehängt hat, scheitert trotzdem beim eigenen Neuladen (1.1).
- **Urteil:** Für sich genommen eine Notlösung. Mit G unnötig.

### D. lazy `ATTACH` ablehnen

- **Funktion:** Das Gateway oder ein Makro prüft den Text von `ATTACH … TYPE iceberg`.
- **Urteil:** Ein Hinweis für Benutzer, keine Lösung. Gehärtete Engines lehnen jedes `ATTACH` ohnehin ab. Mit G
  entfällt der Grund. Die bestehende Warnung von `validate` („Iceberg-`ATTACH` ohne `TABLE_RESOLUTION 'eager'`“)
  sollte bei aktivem G schweigen.

### E. Antworten der Katalogabfrage im Gateway filtern

Verworfen wie bisher. Das Gateway müsste die DataChunks der Antwort dekodieren und neu kodieren, und die Tabellen
verschwänden still.

### E′. Katalog-Request im Gateway umschreiben

- **Funktion:** Das Gateway erkennt PREPARE-Requests mit `query_uuid {0,0}` und der bekannten Tabellenabfrage und
  ersetzt deren `sql_query` durch dasselbe SQL wie G. Umgeschrieben wird nur der Request, nicht die Antwort.
- **Vorteile gegenüber G:**
  - Die Erkennung ist genauer: Das Gateway sieht die `query_uuid` und kennt aus dem Handshake die Version des
    Clients.
  - Es wirkt für jedes Engine-Image und unabhängig von der Autorisierungsfunktion.
- **Nachteile:**
  - Das Gateway muss PREPARE-Bodies neu kodieren. Das bricht den Grundsatz „Bodies byte-genau“, und der Code liegt
    im heißen Pfad.
  - Engines, die ohne Gateway erreicht werden, deckt es nicht ab.
  - Von der Client-SQL hängt es genauso ab wie G.
- **Aufwand:** 3 bis 5 Personentage.
- **Urteil:** Die Alternative, falls das Engine-Image nicht angepasst werden kann. Den Erkennungsteil empfehle ich
  ohnehin als Drift-Wächter (Abschnitt 5.4).

### F. Katalog per Cloud-Rechten einschränken

- **Stand:** In 0.2.0 dokumentiert (#17).
- **Wirkung:** Weniger Namespaces bedeuten weniger Listen-Aufrufe bei jedem Quack-`ATTACH`, gleich mit welcher
  Option. Außerdem kommen weniger fremde Tabellen in den Katalog.
- **Grenze:** Löst das lazy-Problem nicht. Offen bleibt, ob Glue fremde Namespaces ausfiltert oder mit 403 ablehnt.
- **Urteil:** Ergänzen, sobald die Messung zeigt, dass das Listing zählt.

### G. Ungelöste Tabellen als Views (empfohlen)

- **Funktion:** Die Autorisierungsfunktion erkennt die Tabellenabfrage des Clients am Text, mit normalisierten
  Leerzeichen, und gibt stattdessen dieses SQL zurück (Entwurf in 5.1):

  ```sql
  WITH t AS MATERIALIZED (
      SELECT schema_oid, sql, table_name,
             system.main.regexp_matches(sql, ' UNKNOWN(?:\[\])*[,)]') AS unbound
      FROM system.main.duckdb_tables())
  SELECT schema_oid, sql, 'table' FROM t WHERE NOT unbound
  UNION ALL
  SELECT schema_oid, table_name, 'view' FROM t WHERE unbound
  UNION ALL
  SELECT schema_oid, view_name, 'view' FROM system.main.duckdb_views()
  ```

  - Aufgelöste Tabellen bleiben Tabellen.
  - Tabellen mit Platzhalter kommen als Views gleichen Namens beim Client an.
  - Alle anderen Abfragen gibt das Makro unverändert zurück.
  - `duckdb_tables()` läuft dabei nur einmal (`MATERIALIZED`), die REST-Aufrufe sind dieselben wie ohne G.
- **Komponenten:** kurzfristig nur der `initSQL` des Profils; langfristig Engine-Image, Entrypoint, Konfiguration,
  `validate`, Gateway-Metrik und Helm-Chart (Abschnitt 5).
- **Interna und Versionsstabilität:**
  - Der Mechanismus selbst ist dokumentiert: Die Autorisierungsfunktion darf SQL zurückgeben.
  - Intern sind zwei Dinge: der Text der Tabellenabfrage des Clients (seit 2.0.0 unverändert, bis `main`) und
    der Platzhalter der Iceberg-Extension (`__ UNKNOWN`, in der DuckDB-Doku beschrieben).
  - Ändert ein Client den Text, schreibt G nichts um: Das Verhalten ist dann wie heute. Der Drift-Wächter
    meldet das (5.4).
- **Start, `ATTACH`, erste Abfrage:**
  - Start: unverändert. Mit lazy `ATTACH` im `initSQL` gemessen 0,28 s; der Katalog ist dann sofort da, ohne dass
    eine Session ihn anhängen muss.
  - Quack-`ATTACH`: so teuer wie die Listen-Aufrufe (1.3), dazu 0,2 ms für das Makro. Es werden weniger Spalten
    übertragen, weil Views keine haben.
  - Erste Abfrage einer View: ein LoadTable auf der Engine, wie heute unter lazy. Gemessen 20 bis 60 ms im Labor.
- **Risiken:**
  - Parallele Sessions: gemessen unkritisch. Eine Session hängt zur Laufzeit einen zweiten lazy Katalog an und
    fragt weiter ab, während zwei andere Clients die Engine anhängen und abfragen.
  - Veraltete Metadaten: Views sind immer aktuell. Aufgelöste Tabellen sind so aktuell wie heute (1.2).
  - Sicherheit:
    - Keine neuen Rechte. Das umgeschriebene SQL liest nur Katalog-Metadaten, die der Client ohnehin bekommt.
    - Auf gehärteten Engines läuft die Prüfung zuerst. Das Umschreiben folgt nur für zugelassene Texte.
    - G ist keine Sicherheitsgrenze.
  - HA und Gateway-Neustart: G hat keinen Zustand im Gateway, beide sind ohne Belang.
  - Kosten: keine Pods. 0,2 ms pro Query.
- **Grenzen** (gemessen):
  - Views haben im Client keine Spalten in `information_schema.columns` und `duckdb_columns()`, auch nicht nach
    einer Abfrage in derselben Session. GUI-Werkzeuge zeigen eine View ohne Spalten. `DESCRIBE lake.…`
    funktioniert. Wurde die Tabelle auf der Engine einmal abgefragt, kommt sie beim nächsten Quack-`ATTACH` als
    Tabelle mit Spalten an (gemessen).
  - `INSERT INTO lake.… SELECT … FROM <lokale Tabelle>` in eine noch ungelöste Tabelle scheitert mit
    `… is not an table`. `INSERT … VALUES` und alles, was als Ganzes zur Engine geht, funktionieren.
    - Abhilfe: die Tabelle einmal abfragen und neu anhängen, oder `CONNECT`.
  - Eine eigene `quack_authorization_function` eines Profils muss mit G kombiniert werden (5.1).
- **Aufwand:**
  - Kurzfristig 0,5 bis 1 Personentag für Konfiguration und Test.
  - Langfristig 3 bis 5 Personentage für Image, Option, `validate`, Tests und Doku, dazu 1 bis 2 für den
    Drift-Wächter.

### H. Quarantäne: eine Engine nach einem Fremd-`ATTACH` nicht mehr vergeben

- **Funktion:** Bevor das Gateway eine neue Session auf eine geteilte Engine legt, listet es über die
  Kontrollverbindung `duckdb_databases()` und vergleicht mit dem Ausgangsstand von B.
  - Gibt es neue Datenbanken eines konfigurierten Typs (etwa `iceberg`), draint es die Engine: Laufende Sessions
    arbeiten weiter, neue bekommen eine neue Engine.
  - Die alte endet nach ihrer letzten Session.
- **Komponenten:** Engine-Manager (`servesNewLocked`, `Drain`), Upstream-Client, Konfiguration, Metriken. Für die
  Übernahme muss der Drain-Zustand an der Engine liegen.
- **Interna:** nur `duckdb_databases()`.
- **Start, `ATTACH`:** Nach einer Quarantäne wartet die nächste Session auf einen Kaltstart. Jede neue Session kostet
  eine Kontrollabfrage (Millisekunden).
- **Risiken:**
  - Sessions eines Benutzers teilen keinen Zustand mehr. Das ändert die Bedeutung von USER.
  - Mehr Pods; `maxEnginesPerUser` (bei `l` 2) lehnt Sessions ab.
  - Das eigene Neuladen der anhängenden Session löst es nicht.
- **Aufwand:** 5 bis 8 Personentage.
- **Urteil:** Reserve, falls G nicht in Frage kommt.

### 1. Warm-Pool mit eager, auch für USER und GROUP

- **Funktion:** Warm-Engines laden im `initSQL` eager vor. Für USER und GROUP müsste `claimWarmLocked` auch
  Engines mit Schlüssel vergeben; Grenzen und HA-Übernahme müssen den Claim kennen.
- **Wirkung:** Verbirgt die Startzeit von A. Fremde Tabellen, lazy `ATTACH` zur Laufzeit und veraltete Definitionen
  bleiben. Bei langer Wartezeit zeigt das Listing alte Spalten, neue Tabellen werden beim Listing nachgeladen.
- **Kosten:** Jede Warm-Engine reserviert ihre Größe (bei `s` 1 CPU und 4 Gi) dauerhaft.
- **Urteil:** Eine allgemeine Maßnahme gegen Startzeit, aber keine Lösung dieses Problems.

### 2. Hintergrund-Auflösung, Quack-`ATTACH` bis dahin zurückhalten

- **Funktion:** Die Engine startet lazy, ein Job löst alle Tabellen auf, das Gateway hält das `ATTACH` bis dahin.
- **Warum es nicht trägt:**
  - „Alles aufgelöst“ lässt sich nur mit einem vollen Listing feststellen
    (`count(*) FILTER (sql LIKE '%(__ UNKNOWN);') = 0`). Mit fremden Tabellen wird das nie erreicht.
  - Ein zurückgehaltener Handshake über Minuten bricht Clients mit `ssl_fingerprint` nach 30 s ab.
  - Ein lazy `ATTACH` zur Laufzeit bleibt ungelöst.
- **Urteil:** Verworfen. Es ist eager mit mehr Teilen.

### 3. Geteilter Metadaten-Snapshot

- **Funktion:** Ein Job erzeugt Views über `iceberg_scan(<metadata-location>)`.
- **Warum es nicht trägt:**
  - Diese Views lesen den Snapshot zum Zeitpunkt des Jobs: Nicht nur das Schema, auch die Daten sind veraltet.
  - Schreiben ist nicht möglich.
  - Der Job braucht die Rechte aller Profile, oder es braucht einen Job pro Identität. Liefe er im Gateway, bräuchte
    das Gateway Katalogzugriff.
  - Ein lazy `ATTACH` einer Session zur Laufzeit bleibt ungelöst.
- **Urteil:** Verworfen.

### 4. Katalogabfrage auf der Engine umschreiben: ausblenden oder eigenes Schema

Technisch dieselbe Stelle wie G. Ausblenden versteckt Tabellen still, ein eigenes Schema ändert ihre Namen. Views
gleichen Namens behalten beides und funktionieren. Die Fragen aus der Problembeschreibung:

- **Welche SQL schickt der Client?** Die in 1.1.
- **Ist sie über Patch-Versionen gleich?** Ja: 2.0.0, 2.0.1 und `main` sind byte-gleich.
- **Ist das stabil genug?** Mit Erkennung nach Text, Fallback auf das bisherige Verhalten und Drift-Wächter: ja.

### 5. Gezielte Auflösung bei Bedarf

Gibt es nicht. Der Client bindet jede Tabelle jeder Datenbank der Engine, eine Teilmenge genügt nie. Die
„Abkürzung“ ist, die Auflösung überflüssig zu machen, und das tut G.

### 6. Kataloge pro Session isolieren

Gibt es in DuckDB 2.0 nicht: Nur temporäre Objekte gehören einer Verbindung. `duckdb_databases()` kennt auch nicht,
wer eine Datenbank angehängt hat. G macht die Isolation für dieses Fehlerbild überflüssig. Für Secrets und andere
geteilte Zustände bleibt sie ein Thema (B, Härtung).

### 7. Upstream

Abschnitt 8. Am meisten bringt der Feature-Request an duckdb-quack: Er löst das Problem dort, wo es entsteht, ohne
Annahmen über Client-SQL.

## 4. Empfehlung

### 4.1 Kurzfristig: G per Konfiguration, B behalten, messen

1. **G im Lakehouse-Profil:** `catalogViews: true` (5.2). Mit einem Gateway ohne die Option geht es von Hand mit
   dem `initSQL` aus 5.1; der Engine-Image-Stand `2.0.0-0.2.0` reicht, sofern es die Iceberg-Extensions enthält.
   - **Optional:** den Katalog im `initSQL` gleich lazy anhängen. Dann ist er in jeder Session sofort da, und die
     Engine startet in unter einer Sekunde.
2. **`resetOnIdle` behalten.** Es räumt Kataloge weg, die Sessions zur Laufzeit angehängt haben, und hält damit die
   Listen-Aufrufe klein.
3. **Messen** (Abschnitt 7), vor allem die Zahl der Namespaces und die Dauer eines Listings in der Region. Davon hängt
   ab, ob F dringend wird.
4. **Benutzer informieren:**
   - Ungelöste Tabellen erscheinen im Client als Views ohne Spalten. Nach der ersten Abfrage auf der Engine
     erscheinen sie beim nächsten `ATTACH` als Tabellen mit Spalten.
   - Ein Upload lokaler Daten in eine solche Tabelle geht erst, nachdem jemand sie einmal abgefragt und der Client
     den Katalog neu geladen hat.

Warum G und nicht A, C oder H:

- G ist die einzige Option, die alle fünf Fälle abdeckt: parallel, nacheinander, fremde Tabellen, lazy `ATTACH`
  zur Laufzeit und das eigene Neuladen der anhängenden Session.
- Sie kostet keine Pods, keine Startzeit und keine Rechte.
- Sie braucht keinen neuen Pfad im Gateway: Es setzt nur SQL ins `initSQL` und zählt mit.
- Ihre einzige interne Abhängigkeit, der Text der Client-Abfrage, fällt sicher aus: Ändert er sich, verhält sich
  die Engine wie heute.

### 4.2 Langfristig

1. **G als Produktfunktion** (5.2, umgesetzt): `catalogViews` pro Profil, Prüfungen in `validate`, Doku im
   Abschnitt „Kataloge, die Sessions anhängen“. Offen: Compose-Szenario `n` und kind-Szenario `k13` (6.2) als
   automatische End-to-End-Tests; bisher im Labor geprüft (Anhang). Später als Default für alle Profile prüfen;
   G kostet nichts. Ohne Iceberg läuft Compose-Szenario `n` schon: Es prüft Makros, Funktionswahl und das Umschreiben
   der Tabellenabfrage eines echten Clients 2.0.0 (6.2, „Stand der Tests“).
2. **Drift-Wächter im Gateway** (5.4, umgesetzt): Katalogabfragen mit `query_uuid {0,0}` klassifizieren und
   unbekannte mit der Client-Version melden.
3. **Feature-Request an duckdb-quack** einreichen (8.1). Sobald alle Clients eine Version mit dieser Funktion haben,
   G abschalten.
4. **duckdb-iceberg:** den vorhandenen Entwurf (Namespace-Filter, nicht ladbare Tabellen überspringen) um die Punkte
   aus 8.2 ergänzen und einreichen.
5. **F** dort umsetzen, wo das Listing zählt (Messung M2).
6. **Warm-Pool für USER und GROUP** (Option 1, ohne eager) nur, wenn die Startzeit von Engines unabhängig von
   diesem Problem stört.

## 5. Design-Skizze für G

### 5.1 Konfiguration von Hand (Gateway ohne `catalogViews`)

Das ist der Stand vor 5.2. Für statische Engines gilt weiter das Muster aus 5.2 (Datei plus `SET GLOBAL`).

Ungehärtetes Profil (typisch für USER-Engines):

```yaml
profiles:
  lakehouse:
    extends: m
    resetOnIdle: true
    initSQL: |
      -- G: ungelöste Iceberg-Tabellen erreichen Quack-Clients als Views (docs/iceberg-lazy-catalogs.md)
      CREATE OR REPLACE MACRO quackmux_catalog_views(sql) AS
          CASE
              WHEN system.main.length(sql) > 400 OR NOT system.main.contains(sql, 'duckdb_views()') THEN sql
              WHEN system.main.trim(system.main.regexp_replace(sql, '\s+', ' ', 'g')) =
                  ('SELECT schema_oid, sql, ''table'' FROM duckdb_tables() UNION ALL SELECT schema_oid, view_name, ''view'' FROM duckdb_views()' COLLATE c)
              THEN 'WITH t AS MATERIALIZED (SELECT schema_oid, sql, table_name, system.main.regexp_matches(sql, '' UNKNOWN(?:\[\])*[,)]'') AS unbound FROM system.main.duckdb_tables()) SELECT schema_oid, sql, ''table'' FROM t WHERE NOT unbound UNION ALL SELECT schema_oid, table_name, ''view'' FROM t WHERE unbound UNION ALL SELECT schema_oid, view_name, ''view'' FROM system.main.duckdb_views()'
              ELSE sql
          END;
      CREATE OR REPLACE MACRO quackmux_authorize_views(connection_id, sql) AS quackmux_catalog_views(sql);
      SET GLOBAL quack_authorization_function = 'quackmux_authorize_views';
      -- optional: Katalog gleich lazy anhängen
      ATTACH '<account>' AS lakehouse (TYPE iceberg, ENDPOINT_TYPE glue);
```

Gehärtetes Profil:

- Nach `.read /usr/local/share/quackmux/authorize.sql` dieselben zwei Makros anlegen und zusätzlich:

  ```sql
  CREATE OR REPLACE MACRO quackmux_authorize_views_hardened(connection_id, sql) AS
      CASE WHEN quackmux_check(sql, false) THEN quackmux_catalog_views(sql) END;
  SET GLOBAL quack_authorization_function = 'quackmux_authorize_views_hardened';
  ```

- Mit `engine.closeOrphanedConnections` heißt die Variante entsprechend `…_listing_views` und ruft
  `quackmux_check(sql, true)` auf.
- `quackmux_check` liefert `true` oder wirft einen Fehler. Das Umschreiben folgt also nur für zugelassene Texte, und
  Clients können die `quackmux_*`-Makros nicht selbst aufrufen.
- Geprüft im Labor: Erkennen, Umschreiben, unveränderte Benutzer-Queries, Ablehnen von `ATTACH`.

Ablauf:

```
Engine-Start:   initSQL (Makros, Autorisierungsfunktion, optional lazy ATTACH) → quack_serve → postStartSQL
Quack-ATTACH:   Client → Gateway → Engine
                  PREPARE {0,0} Schemas   → Makro: unverändert
                  PREPARE {0,0} Tabellen  → Makro: erkannt → umgeschriebenes SQL auf der Verbindung des Clients
                Client: aufgelöste Tabellen binden, ungelöste als View quack_query_by_name(…) anlegen
Abfrage:        SELECT … FROM lake.lakehouse.ns.t WHERE … → ganze Query zur Engine → lazy LoadTable → Ergebnis
später:         Tabelle ist aufgelöst → nächstes ATTACH bekommt sie als Tabelle
```

### 5.2 Als Produktfunktion (umgesetzt)

Anders als zuerst skizziert, braucht G kein neues Engine-Image und keine Umgebungsvariable: Das Gateway rendert das
`initSQL` ohnehin selbst (`engine.RenderInitSQL`) und setzt die Teile von G dort hinein.

- **Konfiguration:** `profiles.<name>.catalogViews: true`, auch in `profileDefaults` und über `extends`; Default
  `false`. Das gerenderte `initSQL` ändert die Pod-Spezifikation, `engine.replaceOnSpecChange` ersetzt die Engines
  wie bei jeder Änderung des `initSQL`. Helm reicht die Konfiguration unverändert durch, das Schema zählt die Felder
  der Profile nicht auf.
- **Gerendertes `initSQL`:**
  1. die Settings des Profils;
  2. die Makros aus [internal/engine/catalogviews.sql](../internal/engine/catalogviews.sql):
     `quackmux_catalog_views`, `quackmux_authorize_views`, `quackmux_authorize_views_hardened`,
     `quackmux_authorize_listing_views` und ein Platzhalter `quackmux_check` (`CREATE MACRO IF NOT EXISTS`), der mit
     einer klaren Meldung scheitert, falls `authorize.sql` fehlt. Sie stehen vor dem `initSQL`, also vor jedem `USE`:
     Der Quack-Server sucht die Funktion in der Default-Datenbank.
  3. das `initSQL` des Profils. Liest es `authorize.sql`, ersetzt dessen `quackmux_check` den Platzhalter. DuckDB
     bindet Makro-Rümpfe bei jedem Aufruf neu (geprüft), die gehärteten Varianten rufen dann das echte
     `quackmux_check` auf.
  4. die Wahl der Funktion, passend zur bisherigen:

     ```sql
     SET GLOBAL quack_authorization_function = CASE current_setting('quack_authorization_function')
         WHEN 'quack_nop_authorization'    THEN 'quackmux_authorize_views'
         WHEN 'quackmux_authorize'         THEN 'quackmux_authorize_views_hardened'
         WHEN 'quackmux_authorize_listing' THEN 'quackmux_authorize_listing_views'
         -- … die Varianten mit Views bleiben, wie sie sind
         ELSE error(concat('catalogViews: the init SQL sets quack_authorization_function = ''', …))
     END;
     ```

- **`validate`** warnt bei:
  - `catalogViews` mit `provider: static` (das Gateway startet diese Engines nicht);
  - `lock_configuration` in `settings` oder `initSQL` (die Wahl der Funktion scheitert, die Engine startet nicht);
  - einer anderen `quack_authorization_function` im `initSQL`;
  - einem `postStartSQL`, das die Funktion setzt oder `authorize.sql` liest (es ersetzte die Variante mit Views).
  - Die Warnung „Iceberg-`ATTACH` ohne eager“ entfällt mit `catalogViews` und nennt die Option sonst als Abhilfe.
- **Tests:** Klassifizierer und Rendering (`internal/engine`), Warnungen (`internal/config`), Zählung und Begrenzung
  der Client-Versionen im Gateway (`internal/proxy`). Der Text der Schemaabfrage wird gegen die Aufnahme
  `internal/wire/testdata/duckdb-v2.0.0/prepare-catalog-request.bin` geprüft.

### 5.3 Fehlerbehandlung

| Fall | Verhalten |
|---|---|
| Client schickt eine unbekannte Tabellenabfrage (neue Version) | Das Makro gibt sie unverändert zurück: Verhalten wie heute; der Drift-Wächter meldet Version und Text |
| Makro fehlt oder Fehler im `initSQL` | Die Engine startet nicht (`-bail`), der Fehler steht im Engine-Log und in der Admin-API |
| eigene `quack_authorization_function` im `initSQL` oder in `settings` | Start scheitert mit `catalogViews: the init SQL sets quack_authorization_function = '…', which catalog views cannot extend …`; `validate` warnt bei beiden (bei `settings` nur, wenn das `initSQL` die Funktion nicht selbst setzt oder `authorize.sql` liest); eigene Funktion um `quackmux_catalog_views(sql)` ergänzen wie in 5.1 und `catalogViews` ausschalten |
| `QUACKMUX_INIT_SQL_FILE` oder `QUACKMUX_POST_START_SQL_FILE` über `env` des Profils (oder den Container `engine` im `podTemplate`) | Das Image führt die Datei nach dem `initSQL` des Gateways aus, also nach der Funktionswahl. Setzt sie die Funktion oder liest sie `authorize.sql`, ersetzt sie die Variante mit Views ohne Fehler, und `ATTACH`s scheitern wieder wie ohne G. Den Inhalt sieht `validate` nicht; es warnt bei jedem Profil mit `catalogViews`, das eine der Variablen setzt (Provider `kubernetes`; `process` übernimmt `QUACKMUX_*` aus `env` nicht) |
| `lock_configuration` in `settings` oder `initSQL` | Start scheitert mit `Cannot change configuration option "quack_authorization_function" - the configuration has been locked`; gehört ins `postStartSQL` |
| Tabelle lässt sich nicht laden | Sie erscheint als View; eine Abfrage liefert den Fehler von Iceberg (`Table with name … does not exist`, 403 o. ä.) |
| REST-Katalog nicht erreichbar | Die Katalogabfrage scheitert mit dem Fehler des Katalogs, wie ohne G |
| Makro wirft einen Fehler | Würde jede Query ablehnen („Authorization callback failed“). Vermieden durch den Aufbau (nur `CASE`, `regexp`, Vergleich). Compose-Szenario `n` führt `catalogviews.sql` in DuckDB 2.0.0 aus: ohne Autorisierungsfunktion, mit `quackmux_authorize` und mit `quackmux_authorize_listing`, die gehärteten mit allen Fällen von `authorize-cases.tsv` (6.2, „Stand der Tests“). Der Selbsttest des Engine-Images nutzt die Datei nicht |

Gateway-Neustart und HA-Übernahme: G hat keinen Zustand im Gateway außer den Zählern des Drift-Wächters. Makros und Einstellung leben in der Engine und
überstehen jeden Neustart des Gateways; übernommene Sessions sind nicht betroffen. Der Drift-Wächter zählt pro
Replik; Alarme summieren über alle. Die Version eines Clients steht nur in seiner Verbindungsanfrage, nicht in der
Connection-ID: Sessions, die ein Gateway nach einem Neustart oder einer Übergabe übernommen hat, zählt der
Drift-Wächter unter `client_version="adopted"` (nicht unter `none`, das für Clients ohne Version steht), und ihre
erste unbekannte Abfrage loggt er einmal für alle übernommenen Sessions zusammen.

### 5.4 Drift-Wächter im Gateway (umgesetzt)

- **Wo:** `internal/proxy/catalogviews.go`, aufgerufen an der Stelle, an der das Gateway PREPARE-Requests schon für
  Audit und Zeitlimit liest. Nur auf Profilen mit `catalogViews` und nur für `query_uuid {0,0}`.
- **Erkennung:** `engine.ClassifyCatalogQuery` normalisiert die Leerzeichen und vergleicht mit den bekannten Texten
  (`schemas`, `tables`). Ein Text, der `duckdb_schemas(`, `duckdb_tables(` oder `duckdb_views(` aufruft und keinem
  bekannten gleicht, ist `unknown`; alles andere (`BEGIN`, DDL des Clients) zählt nicht. Ein Test prüft, dass
  `catalogviews.sql` denselben Tabellentext enthält.
- **Metrik:** `quackmux_catalog_queries_total{profile,kind,client_version}`; höchstens 32 Client-Versionen, der Rest
  unter `other`; ohne Version `none`, übernommene Sessions `adopted` (5.3). Meldet ein Client einen dieser Namen als
  Version, zählt er unter `other`.
- **Log:** Für `unknown` einmal pro Client-Version eine Warnung mit bis zu 300 Zeichen des Textes (redigiert, wenn
  er nach Credentials aussieht).
- **Alarm:** `kind="unknown"` > 0. Der Text geht dann in `catalogviews.sql` und den Klassifizierer ein.
- **Später:** Der Wächter kann zur Option E′ ausgebaut werden, falls G auf der Engine einmal nicht reicht.

## 6. Testplan (ohne Cloud)

### 6.1 Aufbau

- **Docker Compose**, ergänzt um:
  - `iceberg-rest`: `apache/iceberg-rest-fixture` mit `CATALOG_IO__IMPL=org.apache.iceberg.aws.s3.S3FileIO`,
    `CATALOG_S3_ENDPOINT`, `CATALOG_S3_PATH__STYLE__ACCESS=true` und `CATALOG_WAREHOUSE=s3://warehouse/`;
  - `s3`: MinIO (`quay.io/minio/minio`) oder `motoserver/moto`;
  - einen Seed-Schritt, der mit dem DuckDB-CLI Namespaces und Tabellen anlegt.
- **Engine-Image** mit `DUCKDB_EXTENSIONS="quack httpfs iceberg avro"` bauen; der Default enthält nur `quack httpfs`.
- **Clients:** das CLI 2.0.0 aus dem Image und ein CLI 2.0.1.
- **Labor:** Im Labor dieser Analyse lief dasselbe mit moto aus PyPI und den Python-Paketen `duckdb==2.0.0` und
  `duckdb==2.0.1` (Anhang).
- **Engine-Seite:** Die Engine im Test aktiviert `CALL enable_logging('QueryLog')`, damit Szenarien prüfen können,
  was auf der Engine ankam.

### 6.2 Szenarien

Compose-Szenario `n` deckt T1 bis T9 ab, kind-Szenario `k13` die Fälle mit Pods und HA.

| # | Ablauf | Erwartung |
|---|---|---|
| T1 | Ohne G: Session 1 `CONNECT`, lazy `ATTACH` des Katalogs, Abfrage; Session 2 `ATTACH 'quack:…'` | Session 2 scheitert mit `Type with name UNKNOWN does not exist`: Der Aufbau reproduziert das Problem |
| T2 | Mit G, sonst wie T1; Session 1 bleibt offen | Session 2 hängt an; ungelöste Tabellen sind `VIEW`, aufgelöste `BASE TABLE`; Abfragen auf beide liefern Daten; Query-Log zeigt `WHERE` und `count_star()` auf der Engine |
| T3 | Session 1 endet, Session 3 hängt an (mit und ohne `resetOnIdle`) | Mit `resetOnIdle` sieht sie den Katalog nicht mehr, ohne als Views; beides ohne Fehler |
| T4 | Session 1 nach `DISCONNECT`: `CREATE TABLE lake.main.x AS SELECT 1`, danach `information_schema.tables` | Ohne G Binder-Fehler beim Neuladen, mit G Erfolg |
| T5 | Eine Tabelle unbrauchbar machen (Metadaten in S3 löschen), lazy und eager | `ATTACH` gelingt; die Tabelle ist eine View; ihre Abfrage liefert den Iceberg-Fehler |
| T6 | Ein zweiter Schreiber legt eine Tabelle an und fügt einer vorhandenen Tabelle eine Spalte hinzu | Neue Tabelle erscheint als View; die View liefert die neue Spalte |
| T7 | Gehärtete Engine (`authorize.sql`, gehärtete Variante von G, `postStartSQL`) | Katalog umgeschrieben; `ATTACH`, `quackmux_*` und `getenv` weiter abgelehnt; das Listing des Gateways geht durch |
| T8 | Clients 2.0.0 und 2.0.1; dazu ein Client, der eine veränderte Tabellenabfrage schickt (Roh-Quack-Client aus `internal/quacktest`) | Beide Versionen erkannt; der veränderte Text bleibt unverändert, der Drift-Wächter zählt `unknown` mit der Version |
| T9 | Leistung: 20 Namespaces × 50 Tabellen (Seed-Skript), Quack-`ATTACH` mit G gegen eager vorgewärmt | Zeiten und REST-Aufrufe wie in 1.3 (relativ) |
| T10 | `catalogViews` mit einer eigenen Autorisierungsfunktion im `initSQL` | Engine startet nicht, Meldung `catalogViews: the init SQL sets quack_authorization_function = '…'`; `validate` warnt vorab |
| T11 (kind) | Profil mit `catalogViews` und lazy `ATTACH` im `initSQL`; zwei Sessions desselben Benutzers; dann `kubectl rollout restart` des Gateways bzw. HA-Übernahme (`ha.sh`); dann eine dritte Session | Alle Sessions hängen an und fragen ab; nach der Übernahme werden Sessions übernommen, und ein neues `ATTACH` gelingt |
| T12 (Unit) | Go-Tests des Drift-Klassifizierers mit den Aufnahmen in `internal/wire/testdata/duckdb-v2.0.0` (`prepare-catalog-request.bin`) und neuen Aufnahmen der Tabellenabfrage von 2.0.0 und 2.0.1 | Schemas- und Tabellenabfrage erkannt, andere `{0,0}`-PREPAREs (`quack_active_connections`) nicht |

**Stand der Tests:** Compose-Szenario `n` läuft bisher ohne Iceberg ([test/e2e/README.md](../test/e2e/README.md)).
Drei Engines führen das `initSQL` aus, das das Gateway für Profile mit `catalogViews` rendert (ohne
Autorisierungsfunktion, gehärtet mit `quackmux_authorize` und mit `quackmux_authorize_listing`); `go test
./test/e2e/` hält diese Dateien auf dem Stand des Codes. Statt einer ungelösten Iceberg-Tabelle hat jede Engine eine
Tabelle, deren `CREATE`-Text ` UNKNOWN,` enthält (als Default-Wert). Ein Client 2.0.0 hängt jede Engine direkt an:
Seine echte Tabellenabfrage kommt umgeschrieben zurück (die Ersatztabelle ist im Client eine `VIEW` und liefert ihre
Daten), die Funktionswahl trifft die richtige Variante, und die gehärteten Varianten bestehen alle Fälle von
`authorize-cases.tsv` (T7 ohne Iceberg). Eine vierte Engine setzt die Funktion in `settings` und startet nicht
(T10). Offen bleiben T1 bis T6, T8 und T9 mit Iceberg-REST-Katalog und S3 sowie das kind-Szenario.

## 7. Vor der Entscheidung messen

Auf einer Engine in der Region, mit dem ServiceAccount und der Größe des Lakehouse-Profils, über `CONNECT` oder
`quack_query()`:

| # | Was | Wie | Wofür |
|---|---|---|---|
| M1 | Größe des Katalogs | lazy anhängen, dann `SELECT count(DISTINCT schema_name), count(*) FROM duckdb_tables() WHERE database_name = 'lakehouse'` | Kosten aller Optionen |
| M2 | Dauer eines Listings (lazy) | `SELECT count(*) FROM duckdb_tables();` zweimal, die zweite Zeit zählt; dazu `duckdb_views()` | Untergrenze jedes Quack-`ATTACH`; entscheidet, ob F dringend ist |
| M3 | Dauer eines Quack-`ATTACH` mit G | vom üblichen Client-Standort über das Gateway, `.timer on` | Erlebte Wartezeit |
| M4 | eager in der Region | `ATTACH … TABLE_RESOLUTION 'eager'` und `SELECT count(*) FROM duckdb_tables()` messen; `CALL enable_logging('HTTP')` und `duckdb_logs` für die Latenz pro LoadTable | Vergleich mit den 3 min; Option A oder 1 nur bei wenigen Sekunden |
| M5 | nicht ladbare Tabellen | nach M4: `count(*) FILTER (sql LIKE '%(__ UNKNOWN);')` | Wie viele Views bleiben unter eager; Umfang von F |
| M6 | Quack-`ATTACH` mit vollem eager-Katalog | wie M3 mit vorgewärmtem eager-Katalog | Übertragung der Spalten; erwartet: unwesentlich |
| M7 | Client-Versionen | Admin-API (`clientVersion` der Sessions) oder Gateway-Log | Welche Texte G kennen muss |
| M8 | Parallele Sessions | Admin-API `GET /api/v1/engines` (Feld `sessions`) über einige Tage regelmäßig abfragen; `quackmux_sessions` zählt nur pro Profil | Wie oft der parallele Fall auftritt; Kosten von C und H |

## 8. Feature-Requests

### 8.1 duckdb-quack: nicht bindbare Tabellen als Remote-Views anlegen

Entwurf: [upstream/duckdb-quack-unbindable-tables.md](upstream/duckdb-quack-unbindable-tables.md).

- **Kern:** Scheitert die Bindung einer Remote-Tabelle beim `ATTACH`, soll der Client sie als View anlegen. Das ist
  derselbe Weg, den er für Remote-Views schon geht (`QuackViewCatalogEntry::CreateViewSQL`).
- **Steuerung:** per ATTACH-Option, etwa `UNBINDABLE_TABLES 'view'|'error'`, mit `view` als Default, weil heute
  ein Fehler steht.
- **Alternative:** Der Server definiert die Katalogabfrage selbst, etwa über eine Tabellenfunktion
  `quack_catalog_tables()`, sodass Server sie anpassen können, ohne Client-SQL zu kennen.

### 8.2 duckdb-iceberg: Ergänzungen zum vorhandenen Entwurf

Der Entwurf [upstream/duckdb-iceberg-namespace-filter.md](upstream/duckdb-iceberg-namespace-filter.md) bittet um einen
Namespace-Filter und darum, nicht ladbare Tabellen unter eager zu überspringen. Aus dieser Analyse kommen zwei Punkte
dazu:

- **Fehlgeschlagene LoadTable-Ergebnisse merken.** Unter eager lädt jedes Listing nicht ladbare Tabellen erneut
  (gemessen: ein LoadTable je solcher Tabelle bei jedem Quack-`ATTACH`). Ein Negativ-Cache mit der Lebensdauer von
  `MAX_TABLE_STALENESS` spart diese Aufrufe.
- **Parallelität des eager-Ladens einstellbar machen.** Heute gilt fest `min(8, threads + async_threads)`. Bei
  Tausenden Tabellen und hoher Latenz bestimmt diese Grenze die Dauer. Eine Einstellung (etwa
  `iceberg_max_concurrent_table_loads`) würde eager in der Region beschleunigen.

Englischer Text für das Issue:

> **Under `TABLE_RESOLUTION 'eager'`, every listing re-requests tables whose `LoadTable` failed, and the number of
> concurrent `LoadTable` requests is fixed at 8.** With a shared Glue catalog, tables that cannot be loaded (non-Iceberg
> tables, missing permissions) are re-requested on every `duckdb_tables()` call, which a Quack server runs for every
> client `ATTACH`. Could failed loads be cached like successful ones (for example for `MAX_TABLE_STALENESS`), and
> could the window of concurrent loads (`min(8, threads + async_threads)` in `IcebergTableSet::ScanEagerEntries`)
> become a setting? Listing 1006 tables against a local REST catalog took 9.3 s; with 20 ms added latency per request
> it took 12.8 s (+3.5 s instead of the +20 s of serial loads), so the time is bounded by that window.

## Anhang: Laboraufbau

- **S3:** moto (`pip install "moto[server]"`, `moto_server -p 5000`), Bucket `warehouse`.
- **Katalog:** `docker run --network host -e CATALOG_WAREHOUSE=s3://warehouse/ -e CATALOG_IO__IMPL=org.apache.iceberg.aws.s3.S3FileIO
  -e CATALOG_S3_ENDPOINT=http://127.0.0.1:5000 -e CATALOG_S3_PATH__STYLE__ACCESS=true -e AWS_REGION=us-east-1
  -e AWS_ACCESS_KEY_ID=test -e AWS_SECRET_ACCESS_KEY=test apache/iceberg-rest-fixture`.
- **REST-Aufrufe zählen:** Ein kleiner Reverse-Proxy vor dem Katalog zählt die Aufrufe und verzögert sie auf Wunsch.
- **Engine:** DuckDB 2.0.0 (Python-Paket) mit `httpfs`, `avro`, `iceberg` und `quack`:
  - `CREATE SECRET (TYPE s3, KEY_ID 'test', SECRET 'test', ENDPOINT '127.0.0.1:5000', URL_STYLE 'path', USE_SSL false, REGION 'us-east-1')`;
  - `CALL enable_logging('QueryLog')`;
  - `initSQL` wie in 5.1;
  - `quack_serve('quack:127.0.0.1:<port>', token := '…')`.
- **Katalog anhängen:** `ATTACH 'warehouse' AS lakehouse (TYPE iceberg, ENDPOINT 'http://127.0.0.1:8181', AUTHORIZATION_TYPE 'none')`.
- **Clients:** DuckDB 2.0.0 und 2.0.1 (Python-Pakete) mit `CREATE SECRET (TYPE quack, TOKEN '…', SCOPE 'quack:127.0.0.1:<port>')`
  und `ATTACH 'quack:127.0.0.1:<port>' AS lake`.
- **Seed:** 2 Namespaces × 3 Tabellen mit Daten, 20 Namespaces × 50 Tabellen à 10 Spalten ohne Daten, über DuckDB
  (`CREATE SCHEMA lakehouse.nsX`, `CREATE TABLE lakehouse.nsX.tY (…)`).
- **Versionen:**

  | Paket | quack | iceberg | httpfs | avro |
  |---|---|---|---|---|
  | DuckDB 2.0.0 | `f96420ed46` | `4c0c0874c4` | `77392a7207` | `345c3f4e82` |
  | DuckDB 2.0.1 | `3bc63c01f8` | `f979b5b28a` | `f71cfdb4bf` | `4176191c96` |

### Prüfung der Umsetzung mit dem Gateway

Das gebaute Gateway (`quackmux serve`, Provider `process`, Engine-CLI DuckDB 2.0.0, sonst wie oben; Seed 3
Namespaces × 5 Tabellen), Clients DuckDB 2.0.0 und 2.0.1:

| Fall | Ohne `catalogViews` | Mit `catalogViews` |
|---|---|---|
| Session 1 hängt per `CONNECT` lazy an und bleibt offen; parallele Sessions hängen per Quack an | `Failed to bind remote table … UNKNOWN` | beide Clients hängen in etwa 0,1 s an; aufgelöste Tabelle `BASE TABLE`, die übrigen 14 `VIEW` |
| Abfragen über die Views: `count(*)`, `WHERE id = 7`, `sum`, `DESCRIBE`, `INSERT … VALUES` | – | funktionieren; Session 1 bleibt nutzbar |
| Eigenes Neuladen: `CREATE TABLE lake.main.x AS …`, danach Zugriff auf `lake.…` | Binder-Fehler | funktioniert, auch ein weiterer Upload per CTAS |
| Gehärtet: `authorize.sql` im `initSQL`, Iceberg-URLs in `allowed_directories`, Härtung im `postStartSQL` | – | wie oben; `getenv` und `ATTACH` weiter abgelehnt |
| `images/engine/authorize-test.sh` gegen die gehärtete Engine, mit `quackmux_authorize` und mit `quackmux_authorize_listing` | 225 von 226 | 225 von 226; derselbe Fall (`c16`, `FROM _`) scheitert auch ohne `catalogViews`, weil die CLI beim `process`-Provider kein letztes Ergebnis hält |
| `lock_configuration` im `initSQL` | – | Engine startet nicht (`… the configuration has been locked`), der Client sieht den Fehler; `validate` warnt |
| Metrik nach den Läufen | – | `kind="schemas"` und `"tables"` je Client-Version (2.0.0: 2, ATTACH und Neuladen nach DDL; 2.0.1: 1), kein `unknown` |
