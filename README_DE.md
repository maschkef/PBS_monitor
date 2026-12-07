# PBS Monitor

> **[English Version](README.md)**

Monitoring-Tools für [remote-backups.com](https://remote-backups.com) Cloud-Datastores sowie lokale/selbstgehostete Proxmox Backup Server (PBS) Instanzen — gemeinsam oder jeweils eigenständig nutzbar. Die Web UI zeigt für remote-backups.com-Datastores zusätzlich rsync-, SFTP- und ZFS-recv-Backupdaten an, sofern vorhanden; das automatisierte Alerting wertet PBS-Datastores über Cloud- und lokale Quellen hinweg aus.

Zwei unabhängige Werkzeuge:

1. **Web UI** — Dark-/Light-Theme-Dashboard für ad-hoc Statusprüfungen, Backup-Browsing und Verlaufsdiagramme über alle konfigurierten Quellen
2. **Alerting** — Automatisiertes Monitoring mit Push-Benachrichtigungen via [ntfy](https://ntfy.sh) und optionalen Heartbeat-Pings

Die Web UI kann dieselben Alarmzustände zusätzlich visuell darstellen, das
eigentliche Alerting-Script bleibt aber vollständig eigenständig und ist für
den unabhängigen Betrieb per Cron, Systemd oder Docker gedacht.

**Integration**: Wenn beide Tools aktiv sind, kann die Web UI zur Konfiguration
des Alerting-Systems verwendet werden (Quellen, Zeitpläne, Schwellwerte, ignorierte Gruppen,
ntfy-Einstellungen) über eine Web-Oberfläche anstatt manueller Bearbeitung der
Konfigurationsdateien.

Beide nutzen die [Monitoring API](https://api.remote-backups.com/reference#tag/monitoring-datastores) von remote-backups.com und/oder die native Proxmox Backup Server API.

![Python](https://img.shields.io/badge/python-3.11+-green)
![Docker](https://img.shields.io/badge/docker-verfügbar-blue)

![Dashboard Übersicht](screenshots/02_overview-dark.png)

<details>
<summary>☀️ Light-Mode-Vorschau</summary>

![Dashboard Übersicht (Light Mode)](screenshots/03_overview-light.png)

</details>

> [!TIP]  
> **🐳 Docker-Bereitstellung:** Docker-Unterstützung ist verfügbar und wurde bei mir erfolgreich getestet.
> 
> **Schnellstart:**
> ```bash
> # Option 1: Ein-Befehl-Bereitstellung
> wget -qO quick-deploy.sh https://raw.githubusercontent.com/maschkef/PBS_monitor/main/docker/quick-deploy.sh && bash quick-deploy.sh
> 
> # Option 2: Traditioneller docker-compose Workflow
> mkdir pbs-monitor && cd pbs-monitor
> wget https://raw.githubusercontent.com/maschkef/PBS_monitor/main/docker-compose.yml
> wget https://raw.githubusercontent.com/maschkef/PBS_monitor/main/.env.example -O .env
> nano .env  # Editieren und API_KEY eintragen
> docker compose up -d
> 
> # Dashboard öffnen unter http://localhost:5111
> ```
> 
> Siehe Release-Assets für Dokumentation: [Neueste Version](https://github.com/maschkef/PBS_monitor/releases/latest)

> [!NOTE]
> Dieses Projekt steht in keiner Verbindung zu remote-backups.com und wird weder von ihnen betrieben noch offiziell unterstützt.

---

## Voraussetzungen

**Für die Docker-Bereitstellung (empfohlen):**
- Docker und Docker Compose

**Für die manuelle Installation:**
- Python 3.11+

**Allgemein:**
- Mindestens eine Datastore-Quelle:
  - Ein [remote-backups.com](https://remote-backups.com) Account mit Monitoring API Token (generierbar unter [Dashboard → Settings → Security](https://dashboard.remote-backups.com/settings/security)), **und/oder**
  - Ein lokaler Proxmox Backup Server mit API-Token (`Datastore.Audit` + `Sys.Audit`)

## Setup

```bash
git clone https://github.com/maschkef/PBS_monitor
cd PBS_monitor

# API Key konfigurieren
cp .env.example .env
nano .env  # Editieren und API_KEY eintragen

# Virtuelle Umgebung erstellen und aktivieren
python3 -m venv .venv
source .venv/bin/activate
pip install -r webui/requirements.txt -r alerting/requirements.txt
```

### Eine lokale PBS-Quelle hinzufügen

PBS Monitor kann einen lokal erreichbaren Proxmox Backup Server zusätzlich zur `remote-backups.com`-Cloud überwachen — oder völlig eigenständig. Beide Quellentypen koexistieren in `alerting/config.json` unter `sources: []`:

```json
{
  "sources": [
    {"id": "cloud", "type": "remote_backups",
     "api_base": "https://api.remote-backups.com", "api_key_env": "API_KEY"},
    {"id": "home", "type": "pbs",
     "base_url": "https://pbs.home.lan:8007",
     "token_env": "PBS_HOME_TOKEN"}
  ]
}
```

Anschließend das Token in `.env` eintragen (Format `USER@REALM!TOKENID:SECRET`, erzeugt im PBS-UI unter *Configuration → Access Control → API Token*, mit `Datastore.Audit` + `Sys.Audit` auf `/` + Propagate):

```bash
PBS_HOME_TOKEN=root@pam!monitor:xxxxxxxx-xxxx-xxxx-xxxx-xxxxxxxxxxxx
```

Alerting-Daemon und Web UI nach dem `.env`-Edit neu starten. Für selbstsignierte TLS-Zertifikate den SHA-256-Fingerprint via `fingerprint`-Feld pinnen — Details siehe [docs/pbs_source.md](docs/pbs_source.md). Der Tab **Settings → Sources** der Web UI bietet dieselbe Konfiguration grafisch ohne JSON-Bearbeitung, zeigt ob die referenzierten Umgebungsvariablen gesetzt sind (`✓ API_KEY set` / `✓ PBS_HOMELAB_TOKEN set`) und enthält einen 4-stufigen Live-Verbindungstest (**Settings**, **API reachable**, **Credentials & permissions**, **Datastore discovery**):

![Sources-Einstellungen](screenshots/15_settings-sources.png)

<details>
<summary>🎬 Live-Verbindungstest als Demo ansehen</summary>

![Demo: Source-Verbindungstest](screenshots/demos/sources_connection_test.gif)

</details>

---

## Tool 1: Web UI

Ein grafisches Dashboard um den Status aller Datastores auf einen Blick zu prüfen.

### Starten

```bash
# Aus dem Repository-Root, mit aktivierter virtueller Umgebung
python -m webui.app
```

Dashboard öffnen: [http://127.0.0.1:5111](http://127.0.0.1:5111)

> **Produktivbetrieb:** Die App wird standardmäßig von [Waitress](https://docs.pylonsproject.org/projects/waitress/) ausgeliefert (in `requirements.txt` enthalten), wodurch die Flask-Development-Server-Warnung entfällt. Mit `FLASK_DEBUG=1` in `.env` kann bei Bedarf wieder auf den Flask Dev-Server mit Auto-Reload umgeschaltet werden.

<details>
<summary><strong>Features</strong></summary>

- **Multi-Source-Dashboard** — zeigt `remote-backups.com` Cloud-Datastores (Cloud-Icon-Badge) und lokale PBS-Instanzen (Server-Icon-Badge) gemeinsam in einer Ansicht, mit Fehlerisolierung je Quelle
- **Storage-Gauge** mit Farbcodierung (grün < 80% < gelb < 90% < rot)
- **GC- & Verification-Status** als Badges mit Zeitangaben (letzte Ausführung, nächster Lauf)
- **Retention-Policy** — Übersicht der Prune-Konfiguration (keep last/hourly/daily/weekly/monthly/yearly)
- **Autoscaling-Konfiguration** — Schwellwerte und Modus
- **Light / Dark Mode** — passt sich automatisch an das System-Theme an, inkl. manuellem Toggle (🌓) im Header
- **Immutable Backup & Replication Status**
- **Backup Browser** — PBS-Namespaces, spezifische Backup-Gruppen, Snapshots und andere Protokolle (rsync, sftp, zfs-recv) direkt in der UI durchsuchen; jeder Snapshot zeigt Größe, Dateianzahl und seinen Verifikationsstatus (`✓ verified` / verify failed / unverified)

  <details>
  <summary>Screenshot & Demo anzeigen</summary>

  ![Backup Browser](screenshots/05_backup-browser.png)
  ![Demo: Backup-Browser & Status-Feed](screenshots/demos/backup_browser_and_status.gif)

  </details>

- **Alerting-Konfiguration** — wenn das Alerting-System aktiv ist, bietet die Web UI eine vollständige Oberfläche zur Konfiguration aller Alerting-Einstellungen: Quellen, Zeitpläne, Schwellwerte, ignorierte Gruppen, ntfy-Einstellungen, Ruhezeiten, Benachrichtigungs-Prioritäten und mehr
- **Editierbare Gruppen-Schedules** — gelernte Zeitpläne können in der Web UI geprüft, angepasst und gesperrt werden; Intervall-Schedules unterstützen eine optionale Ankerzeit (z. B. `06:00` → Backups erwartet um 06:00, 08:00, 10:00 …)
- **Nächstes Backup** — jede Backup-Gruppe im Alerting-Panel zeigt den berechneten nächsten erwarteten Backup-Zeitpunkt basierend auf dem aktiven Schedule
- **Ignorierte Gruppen** — Alerts für spezifische Backup-Gruppen direkt über das Web-Interface stummschalten; ignorierte Gruppen werden in einer ausklappbaren Liste angezeigt und können jederzeit reaktiviert werden (Unignore)
- **Usage-History-Chart & PBS-RRD-Backfill** — Liniendiagramm pro Datastore mit linker %-Achse und rechter SI-Byte-Achse, Polylinien für Verwendung in %, verwendete Bytes und Gesamtgröße (Referenzlinie), interaktivem Tooltip mit vertikalem Crosshair zum nächstgelegenen Sample und einem Range-Selektor (7d / 30d / 90d / 365d / all). **Ziehen innerhalb des Charts** zoomt in ein eigenes Zeitfenster (in der Meta-Line mit Reset-Button angezeigt); **Klick auf einen Legenden-Eintrag** blendet einzelne Serien ein- oder aus (verwendet %, Datenpunkte, verwendete Bytes, Gesamtgröße, Backfill, warn/crit-Schwellen — Datenpunkte sind standardmäßig ausgeblendet). Der Alerting-Daemon persistiert Samples getiert in den State (raw → stündlich → 6-stündlich → täglich per Median-Aggregation), sodass die Historie deutlich über das Live-Fenster der API hinauswächst; bei lokalen PBS-Quellen importiert der erste Monitor-Lauf (oder der Button **Reimport history** im Chart-Header) zusätzlich die historische Auslastung direkt aus den nativen RRD-Daten des PBS (`day`/`month`/`year`/`decade`) und stellt sie als gestrichelte `Backfill (PBS RRD)`-Linie neben den regulär gepollten Werten dar. Retention und Sampling sind im Settings-Tab **Usage History** konfigurierbar

  <details>
  <summary>Screenshot & interaktive Zoom-Demo anzeigen</summary>

  ![Usage-History-Chart](screenshots/06_usage-history-chart.png)
  ![Demo: Usage-History-Zoom](screenshots/demos/usage_history_zoom.gif)

  </details>

- **Rescale-History** — Timeline von Autoscaling-Events und manuellen Resizes mit konfigurierbarem Zeitraum (7d / 14d / 30d / 90d / 365d / all, Standard 30d); der Alerting-Daemon fügt neue Events in den lokalen State ein, sodass die Marker im Diagramm über das ~30-Tage-Fenster der API hinaus erhalten bleiben
- **Benachrichtigungs-Log** — persistente History aller gesendeten Alerts (inkl. Test-Benachrichtigungen); über den **📋 Log**-Button in der Kopfzeile einsehbar, komplett löschbar oder zeilenweise entfernbar

  <details>
  <summary>Screenshot anzeigen</summary>

  ![Benachrichtigungs-Log](screenshots/07_notification-log.png)

  </details>

- **About-Tab** — zeigt aktuelle laufende Version und Umgebung (Docker/Native) inklusive manuellem GitHub-Release-Updatecheck

  <details>
  <summary>Screenshot anzeigen</summary>

  ![About-Tab](screenshots/17_settings-about.png)

  </details>

- **Visuelles Alerting** — aktuelle Alarmzustände, Quittierungs-Steuerung und gelernte Backup-Fenster direkt im Dashboard
- **Platform-Status-Integration** — Footer-Links zu remote-backups.com und zur öffentlichen Statusseite; der Footer-Link **Status Feed** (oder ein Klick auf das gelbe Incident-Banner über dem Dashboard) öffnet ein Modal mit den aktuellen Incidents und Wartungen von `status.remote-backups.com` (Status-Pill, Badges für `ONGOING`/`RESOLVED` und `INCIDENT`/`MAINTENANCE`, Chips für betroffene Hosts sowie dem Filter **Only my hosts** auf Basis der konfigurierten Host-Overrides). Ein gelbes Banner erscheint über dem Dashboard, sobald der aggregierte Plattform-Status nicht operational ist oder ein konfigurierter Host in einem offenen Incident auftaucht

  <details>
  <summary>Screenshot anzeigen</summary>

  ![Status-Feed-Modal](screenshots/08_status-feed.png)

  </details>
- **Platform-Stats** — Gesamtspeicher, Backup-Count und Traffic der Plattform
- **Zweistufige Aktualisierung** — der **⟳ Refresh**-Button führt eine vollständige Aktualisierung durch (alle Daten inkl. Rescale-Log, Backup-Inventar und Platform-Stats); der **Auto-Refresh**-Timer lädt dagegen nur häufig wechselnde Daten nach (Speicher-Metriken, GC-/Verification-Zeitangaben, Replikations-Sync, Alerting-Zustand). Das reduziert die API-Aufrufe beim automatischen Refresh von ~22+ auf ~4 (bei einem typischen Account mit drei Datastores). Über jeden Button und das Intervall-Dropdown zeigt ein Tooltip, was dabei geladen bzw. ausgelassen wird.
- **Auto-Refresh** Toggle mit konfigurierbaren Intervallen von 5 bis 30 Minuten, Standard: 10 Minuten
- **Gesundheitsbewertung** pro Datastore (healthy / warning / critical)

</details>

<details>
<summary><strong>Authentifizierung</strong></summary>

Die Web UI ist standardmäßig offen zugänglich. Um sie mit einem Passwort zu schützen, `WEBUI_PASSWORD` in `.env` setzen:

```ini
WEBUI_PASSWORD=dein-sicheres-passwort
# Optional, für stabile Sessions über Neustarts hinweg:
# Einen beliebigen langen Zufallstext eintragen. Wenn leer, wird beim Start automatisch ein Schlüssel generiert (Sessions gehen bei Neustart verloren).
WEBUI_SECRET_KEY=
```

Wenn `WEBUI_PASSWORD` gesetzt ist, werden nicht eingeloggte Besucher zur Login-Seite weitergeleitet. Leer lassen, wenn die Zugangskontrolle bereits auf Netzwerkebene erfolgt (z. B. Traefik + OAuth2-Proxy).

![Login-Seite](screenshots/01_login.png)

</details>

<details>
<summary><strong>Umgebungsvariablen</strong></summary>

Die folgenden Variablen können in `.env` gesetzt werden:

| Variable | Standard | Beschreibung |
|----------|----------|--------------|
| `WEBUI_PASSWORD` | *(leer)* | Dashboard-Passwort. Leer lassen um Authentifizierung zu deaktivieren |
| `WEBUI_SECRET_KEY` | *(auto-generiert)* | Flask Session-Signing-Key. Wird beim Start automatisch generiert wenn nicht gesetzt (Sessions werden bei Neustart ungültig) |
| `WEBUI_PORT` | `5111` | Port auf dem der Webserver lauscht |
| `WEBUI_HOST` | `127.0.0.1` | Bind-Adresse. Auf `0.0.0.0` setzen um auf allen Interfaces erreichbar zu sein |
| `WEBUI_READ_ONLY` | `0` | Auf `1` setzen um alle Schreiboperationen zu deaktivieren (Konfig-Änderungen, Regeländerungen, Gruppen ignorieren, Live-Test) |
| `FLASK_DEBUG` | `0` | Auf `1` setzen um Flask Debug-Modus zu aktivieren. **Nicht** im Produktivbetrieb verwenden |
| `WEBUI_SECURE_COOKIES` | `0` | Auf `1` setzen um den `Secure`-Flag auf Session-Cookies zu setzen. Aktivieren wenn das Dashboard über HTTPS ausgeliefert wird (z. B. hinter einem TLS-terminierenden Reverse Proxy) |
| `WEBUI_HIDE_SERVER_PATHS` | `0` | Auf `1` setzen um serverseitige Dateisystempfade aus dem `/api/webui/info`-Endpoint auszublenden (Alerting-Datenverzeichnis, Python-Executable). Empfohlen wenn das Dashboard öffentlich erreichbar ist |
| `WEBUI_PROXY_COUNT` | `0` | Anzahl der vertrauenswürdigen Reverse-Proxy-Hops vor Flask. Wenn ungleich 0, liest Flask die echte Client-IP aus `X-Real-IP` (von Traefik standardmäßig gesetzt) oder aus `X-Forwarded-For`. Auf die Anzahl der selbst betriebenen Proxys setzen, z. B. `1` für einen einzelnen Traefik, `2` für nginx → Traefik → Flask |
| `WEBUI_CSP` | *(eingebaute Policy)* | Optionaler Override für den `Content-Security-Policy`-Response-Header. Nur setzen, wenn ein Reverse Proxy oder Embedding-Setup eine eigene Policy benötigt |

> [!TIP]
> **Reverse-Proxy-Setup:** `WEBUI_PROXY_COUNT` auf die Anzahl der selbst betriebenen Proxy-Hops setzen. Wenn gesetzt, prüft Flask zuerst `X-Real-IP` (wird von Traefik direkt auf die Client-IP gesetzt) und fällt auf `X-Forwarded-For` zurück. So zeigen Rate-Limiting und Login-Audit-Logs immer die echte Client-IP. Zusätzlich `WEBUI_SECURE_COOKIES=1` aktivieren, wenn TLS vom Proxy (z. B. Traefik) terminiert wird.

</details>

<details>
<summary><strong>Dashboard-Sektionen</strong></summary>

Das Dashboard zeigt pro Datastore eine Karte mit vier Sektionen:

| Sektion | Inhalt |
|---------|--------|
| **Storage** | Auslastung in %, verwendet/frei in GB, Backup-Anzahl |
| **Jobs** | GC-Status und Verification-Status mit Zeitangaben |
| **Retention** | Prune-Schedule und Keep-Werte als Übersicht |
| **Features** | Autoscaling, Immutable Backups, Replication |

</details>

---

## Tool 2: Alerting

Ein Monitoring-Script das regelmäßig den Status prüft und bei Problemen Push-Benachrichtigungen via [ntfy](https://ntfy.sh) sendet.

Dieses Script ist absichtlich unabhängig von der Web UI, damit es eigenständig
auf einem Server per Cron laufen kann.

![Alerting Übersicht](screenshots/04_alerting-panel.png)

*Visuelles Alerting-Panel mit aktiven und quittierten Alerts, gelernten/gesperrten Gruppen-Schedules, ignorierten Gruppen sowie der lokalen PBS-Datastore-Karte darunter.*

### Setup

Wenn du das Dashboard oder das Alerting-Skript ohne Konfigurationsdatei startest, wird automatisch eine Standardkonfiguration erstellt, die du dann in der Web UI oder direkt in der Datei bearbeiten kannst.

### Nutzung

```bash
# Einmaliger Check
python -m alerting.monitor

# Daemon-Modus (nutzt daemon_interval_seconds aus der Config)
python -m alerting.monitor --daemon

# Daemon-Modus mit explizitem Override (alle 30 Minuten)
python -m alerting.monitor --daemon 1800
```

<details>
<summary><strong>Features</strong></summary>

- **Multi-Source-Monitoring & PBS-RRD-Backfill** — prüft sowohl `remote-backups.com` Cloud-Datastores als auch lokale Proxmox Backup Server; importiert beim ersten Lauf die native PBS-RRD-Historie, sodass Verlaufsdiagramme direkt gefüllt starten
- **Alert-Quittierung (Acknowledge)** — bekannte aktive Alarme direkt im visuellen Alerting-Panel mit Ablaufzeit oder „until resolved"-Bedingung und optionaler Notiz stummschalten (`Acknowledge` / `Unacknowledge`); quittierte Alerts bleiben mit `Acknowledged (expires in ...)`-Badge sichtbar und lösen keinen externen Heartbeat-Fail-Ping aus
- **Storage-Überwachung** — Warnung bei 80%, kritisch bei 90%
- **GC-Überwachung** — Alert bei Fehler oder wenn GC überfällig ist (> 36h)
- **Verification-Überwachung** — Alert bei Fehler oder überfällig (> 14 Tage)
- **Backup-Inventarisierung** — sammelt PBS-Snapshots namespace- und gruppengenau als Grundlage für lernendes Alerting
- **Totalausfall-Erkennung** — Sofort-Alarm wenn Backup-Browser und Aggregat-Metrik gemeinsam auf 0 fallen
- **Snapshot-Verschwinden-Erkennung** — warnt wenn die Snapshot-Anzahl einer Gruppe unter die `keep_last`-Prune-Policy fällt und so eine unerwartete Löschung außerhalb des normalen Prunings anzeigt
- **Gelernte Backup-Fenster** — leitet konservative Wochentag-/Zeit-Slots pro Backup-Gruppe aus beobachteten Snapshots ab
- **Missed-Backup-Alerts** — warnt bei verpassten gelernten Backup-Fenstern und behandelt manuelle Off-Schedule-Läufe als Ausreißer; kann diese Alerts optional auf normale Priorität herabstufen und Wiederholungen bis zum nächsten erwarteten Backup unterdrücken, wenn am selben Tag bereits ein Off-Schedule-Snapshot erkannt wurde
- **Gesperrte Gruppenregeln** — manuelle Zeitpläne können das Lernen für einzelne Backup-Gruppen übersteuern; Intervall-Schedules akzeptieren eine optionale Ankerzeit (HH:MM), sodass die Erwartung an einem festen Startzeitpunkt ausgerichtet ist statt am letzten beobachteten Backup
- **Ignorierte Gruppen** — Backup-Gruppen können über die UI oder Konfiguration komplett vom Monitoring ausgeschlossen und jederzeit über die Web UI wieder reaktiviert werden
- **Replication-Lag-Alerts** — warnt wenn eine konfigurierte Replikation deutlich hinterherhängt; der Schwellwert ist `max(interval + grace, interval × multiplier)` mit konfigurierbarem Multiplikator (Standard `2.0`, muss > 1.0 sein) und Grace-Minuten (Standard `30`)
- **Host-Offline-Erkennung** — Alert wenn der Server nicht erreichbar ist
- **Immutable Backup Warnung** — Alert bei pending Disable-Request
- **API-Health-Check** — Prüft die Plattform-Erreichbarkeit
- **Status-Feed-Enrichment** — Backup- und API-bezogene Alerts werden gegen den JSON-Status-Feed von remote-backups.com abgeglichen und um aktuell offene oder kürzlich zeitlich überlappende Incidents des zugeordneten Hosts angereichert. Der Alert-Host wird in drei Stufen aufgelöst: `status_feed.default_host` → `host_overrides` pro Datastore → `host_overrides` pro Datastore + Namespace. Konfigurierbar im Web-UI-Settings-Tab **Status Feed**
- **Quiet Hours** — Niedrig-priore Alerts nachts unterdrücken
- **Konfigurierbare Benachrichtigungs-Prioritäten** — ntfy-Priorität pro Severity-Tier (Warning / Critical) festlegen und optional für jeden einzelnen Alert-Typ überschreiben (z. B. "GC Never Ran" unabhängig von anderen Warnings leiser stellen, oder einen Typ auf `ignore` setzen um ihn komplett zu unterdrücken); dieselbe Skala 1–5 nutzt auch der Quiet-Hours-Mindestschwellwert
- **Alert-Cooldown** — Verhindert Spam bei anhaltenden Problemen
- **Persistenter State** — versionierte Snapshot-Historie pro Backup-Gruppe
- **Benachrichtigungs-History-Log** — jeder versendete Alert (inkl. Test-Benachrichtigungen aus der Web UI) wird an `notification_log.json` angehängt; über das 📋 Log-Panel der Web UI einsehbar und löschbar
- **Push-Sync-Links (PBS → Cloud)** — deklarativer Verweis von einem lokalen PBS-Datastore (Push-Quelle) auf einen `remote-backups.com`-Datastore (Push-Ziel). Der Monitor unterdrückt kaskadierte `Missed Backup Window`-Alarme auf dem Ziel, warnt pro Gruppe wenn ein Snapshot nach Push-Fenster + Grace noch fehlt (`Push Sync Missed` / `Push Group Missing`) und korreliert optional mit einem echten PBS-`/config/sync`-Job (Running-Task-Hold und sofortiger `Push Sync Failed`). Konfigurierbar unter **Settings → Push Links**; vollständige Referenz: [docs/sync_links.md](docs/sync_links.md)

![Demo: Alerting-Workflow](screenshots/demos/alerting_workflow.gif)

</details>

<details>
<summary><strong>Konfiguration (Web UI oder manuell)</strong></summary>

**Option 1: Über die Web UI (empfohlen bei Verwendung beider Tools)**

Wenn du das Web UI Tool verwendest (siehe oben), kannst du alle Alerting-Einstellungen über die Weboberfläche konfigurieren:

1. Web UI aus dem Repository-Root starten: `python -m webui.app`
2. [http://127.0.0.1:5111](http://127.0.0.1:5111) öffnen
3. Zahnrad-Symbol (⚙️) klicken um **Alerting-Konfiguration** zu öffnen
4. Push-Benachrichtigungen konfigurieren:
   - **ntfy Topic**: Topic-Name eingeben (z.B. "meine-pbs-alerts") um Benachrichtigungen zu aktivieren
   - **ntfy URL**: Meist `https://ntfy.sh` (Standard)
   - **ntfy Token**: Optional, für private ntfy-Instanzen

5. Alert-Prioritäten unter **Notifications → Alert Priorities** festlegen: die Selektoren **Warning** und **Critical** setzen die Standard-Priorität je Schweregrad. Unter **Per-Alert Priority Overrides** kann die Priorität für einzelne Alert-Typen individuell überschrieben werden (z. B. "All Backups Gone" immer auf Urgent, "GC Never Ran" stumm stellen oder einen Typ auf `ignore` setzen und vollständig unterdrücken). Dieselbe Skala 1–5 gilt auch für **Quiet Hours → Minimum priority to send**.

   ![Benachrichtigungen & Alert-Prioritäten](screenshots/09_settings-notifications.png)

6. Weitere Einstellungen nach Bedarf anpassen (Schwellwerte, Ruhezeiten, Schedule-Learning, Usage History, Status Feed, Sources, Daemon-Intervall, etc.)

   ![Schwellwert-Einstellungen](screenshots/10_settings-thresholds.png)
   ![Quiet Hours](screenshots/11_settings-quiet-hours.png)
   ![Schedule-Learning](screenshots/12_settings-schedule-learning.png)

   <details>
   <summary>Weitere Settings-Tabs (Usage History, Status Feed, Sources, About)</summary>

   ![Usage-History-Einstellungen](screenshots/13_settings-history.png)
   ![Status-Feed-Einstellungen](screenshots/14_settings-status-feed.png)
   ![Sources-Einstellungen](screenshots/15_settings-sources.png)
   ![About-Einstellungen](screenshots/17_settings-about.png)

   </details>

7. Einstellungen speichern

**Option 2: Manuelle Bearbeitung der Konfigurationsdatei**

Alternativ die `alerting/config.json` direkt bearbeiten. Alle verfügbaren Parameter sind im Dropdown **Konfigurationsdatei-Referenz** weiter unten beschrieben:

```bash
# alerting/config.json bearbeiten und mindestens ntfy_topic setzen, wenn Push-Benachrichtigungen gewünscht sind
# Monitoring-API-Token separat über API_KEY in der Umgebung oder .env setzen
```

</details>

<details>
<summary><strong>Betrieb (Cron / Systemd)</strong></summary>

**Cron-Job (empfohlen)**

```bash
# Alle 30 Minuten prüfen
*/30 * * * * cd /path/to/PBS_monitor && /path/to/PBS_monitor/.venv/bin/python -m alerting.monitor >> /var/log/pbs-monitor.log 2>&1
```

![Cron-Einstellungen (ohne Docker)](screenshots/16_settings-cron-no-docker.png)
![Cron-Einstellungen (Docker)](screenshots/16_settings-cron-docker.png)

**Systemd Service (Alternative für Dauerbetrieb)**

Für den Dauerbetrieb auf Linux-Systemen ohne Docker kann anstelle von Cron ein `systemd` Service im Daemon-Modus eingerichtet werden. Erstelle dazu eine Datei `/etc/systemd/system/pbs-monitor-alerting.service`:

```ini
[Unit]
Description=PBS Monitor Alerting Daemon
After=network.target

[Service]
Type=simple
User=DEIN_USER
WorkingDirectory=/pfad/zu/PBS_monitor
ExecStart=/pfad/zu/PBS_monitor/.venv/bin/python -m alerting.monitor --daemon
Restart=on-failure
RestartSec=10

[Install]
WantedBy=multi-user.target
```

Danach mit `sudo systemctl daemon-reload && sudo systemctl enable --now pbs-monitor-alerting.service` aktivieren.

</details>

<details>
<summary><strong>Konfigurationsdatei-Referenz</strong></summary>

Bei manueller Konfiguration (Option 2 oben) wird die Datei `alerting/config.json` beim ersten Start automatisch aus `alerting/config.json.example` kopiert, falls sie noch nicht existiert. Du kannst sie jedoch auch vorab manuell erstellen:

```json
{
  "_comment_api": "Base URL of the Monitoring API",
  "api_base": "https://api.remote-backups.com",
  
  "_comment_ntfy": "Push-Benachrichtigungseinstellungen. ntfy_topic konfigurieren um externe Benachrichtigungen zu aktivieren. Leer lassen zum Deaktivieren.",
  "ntfy_url": "https://ntfy.sh",
  "ntfy_topic": "",
  "ntfy_token": "",

  "_comment_heartbeat": "Optionale HTTP(S) GET Ping-URLs. heartbeat_url wird bei fehlerfreiem Check gepingt (Success). heartbeat_fail_url wird gepingt wenn Alerts erkannt wurden. Ist nur heartbeat_url gesetzt, wird bei Alerts kein Ping gesendet — der Timeout signalisiert das Problem.",
  "heartbeat_url": "",
  "heartbeat_fail_url": "",
  
  "_comment_ignored": "List of objects describing backup groups to ignore.",
  "ignored_groups": [],
  
  "_comment_thresholds": "Warning and critical thresholds for datastore events. replication_stale_multiplier and replication_stale_grace_minutes control when the 'Replication Stale' alert fires: threshold_minutes = max(interval + grace, interval * multiplier). Multiplier must be > 1.0 (otherwise an alert would fire on every interval).",
  "thresholds": {
    "storage_warn_percent": 80,
    "storage_crit_percent": 90,
    "gc_max_age_hours": 36,
    "verification_max_age_days": 14,
    "replication_stale_multiplier": 2.0,
    "replication_stale_grace_minutes": 30
  },
  
  "_comment_quiet_hours": "Suppresses lower-priority alerts during specified hours.",
  "quiet_hours": {
    "enabled": false,
    "start": "22:00",
    "end": "07:00",
    "min_priority": 4
  },
  
  "_comment_priorities": "ntfy-Priorität für ausgehende Alerts. Bereich 1–5 (5=urgent, umgeht DND). 'warning' und 'critical' sind Tier-Defaults nach Schweregrad. 'per_alert' erlaubt individuelle Overrides pro Alert-Typ — auf 1-5 setzen für feste Priorität, auf 'ignore' setzen zum Unterdrücken, oder Schlüssel weglassen/null setzen um auf den Tier-Default zurückzufallen.",
  "notification_priorities": {
    "warning": 4,
    "critical": 5,
    "per_alert": {}
  },
  
  "_comment_learning": "Toggles dynamic learning for missed backup window detection. When downgrade_when_offschedule is true, missed-backup alerts are sent at normal priority (instead of high) and suppressed until the next expected snapshot if an off-schedule backup was already detected on the same day. snapshot_retention_count also caps how many snapshots per group are shown in the backup browser. observed_snapshot_history_max is the longer-term snapshot history retained for schedule inference.",
  "schedule_learning": {
    "enabled": true,
    "timezone": "local",
    "history_window_days": 60,
    "min_occurrences": 2,
    "time_tolerance_minutes": 30,
    "due_grace_minutes": 30,
    "stale_after_days": 8,
    "snapshot_retention_count": 50,
    "observed_snapshot_history_max": 1000,
    "downgrade_when_offschedule": true
  },
  
  "_comment_cooldown": "Minimum minutes to wait before repeating an alert of the same type.",
  "alert_cooldown_minutes": 60,
  
  "_comment_daemon": "Interval for daemon mode checks in seconds.",
  "daemon_interval_seconds": 1800,

  "_comment_storage_history": "Retention und Sampling für das Usage-History-Chart pro Datastore. Samples werden bei jedem Alerting-Daemon-Lauf gesammelt. Getiertes Downsampling verschiebt alte Samples in gröbere Buckets: raw → stündlich (Median je Stunde) → 6-stündlich (Median je 6h) → täglich (Median je Tag). raw_retention_days: wie lange Rohsamples gehalten werden, bevor sie in den stündlichen Tier promotet werden. hourly_retention_days: wie lange stündliche Mediane gehalten werden, bevor sie in 6-stündlich promotet werden. sixhour_retention_days: wie lange 6-stündliche Mediane gehalten werden, bevor sie in den täglichen Tier promotet werden. daily_retention_days: null = Mediane im täglichen Tier dauerhaft behalten, sonst Tage. min_sample_interval_seconds: Mindestabstand zwischen Rohsamples (Dedup bei schnellen Daemon-Reruns). rescale_history_max_entries: maximale Anzahl der pro Datastore gespeicherten Plan-Rescale-Events (als Marker im Chart dargestellt).",
  "storage_history": {
    "raw_retention_days": 7,
    "hourly_retention_days": 30,
    "sixhour_retention_days": 90,
    "daily_retention_days": null,
    "min_sample_interval_seconds": 300,
    "rescale_history_max_entries": 1000
  },

  "_comment_pbs_backfill": "Einmaliger Import der nativen RRD-Historie eines PBS-Datastores beim ersten erfolgreichen Poll (sowie jederzeit über den Button 'Reimport history' in der Web UI). Füllt das Usage-History-Chart mit vergangenen Samples.",
  "pbs_backfill": {
    "enabled": true,
    "timeframes": ["day", "month", "year", "decade"],
    "cf": "AVERAGE"
  },

  "_comment_status_feed": "Reichert Backup-/API-bezogene Alerts mit Kontext von der remote-backups.com-Statusseite an. Wenn ein Backup-bezogener Alert feuert, holt der Daemon den Status-Feed (prozessintern gecached) und hängt aktuell offene oder zeitlich überlappende Incidents für den konfigurierten Host an. 'url' zeigt auf den JSON-Feed. 'cache_minutes' begrenzt wie oft der Feed neu geholt wird. 'lookback_minutes' steuert, wie weit zurück ab Alert-Zeitpunkt ein Incident noch als 'möglicherweise verwandt' gilt. 'default_host' ist der globale Fallback-Host für das Matching (z. B. 'dus1-1.pbs-host.de'); Overrides pro Datastore / Namespace liegen in 'host_overrides'.",
  "status_feed": {
    "enabled": true,
    "url": "https://status.remote-backups.com/index.json",
    "cache_minutes": 10,
    "lookback_minutes": 120,
    "default_host": ""
  },

  "_comment_host_overrides": "Overrides pro Datastore (und optional pro Namespace) für den Host, der beim Matchen gegen den Status-Feed benutzt wird. Jeder Eintrag: {datastore_id, namespace, host}. Ein leerer Namespace gilt für den gesamten Datastore. Aufgelöst wird vom spezifischsten Treffer: (datastore_id, namespace) > (datastore_id, '') > status_feed.default_host.",
  "host_overrides": [],

  "_comment_sources": "Optionale Liste von Datastore-Quellen (Cloud + lokaler PBS). Leer [] lassen, um das Top-Level-Feld api_base als einzelne implizite remote_backups-Quelle zu nutzen.",
  "sources": [],

  "_comment_sync_links": "Optionale deklarative Push-Sync-Links zwischen einem Quell-Datastore (typischerweise ein lokaler PBS) und einem Ziel-Datastore (typischerweise remote-backups.com). Siehe docs/sync_links.md.",
  "sync_links": []
}
```

Manuelle und gesperrte Gruppen-Schedules werden separat in `alerting/group_rules.json` gespeichert.
Unterstützte manuelle Schedule-Typen sind `daily`, `weekly` und `interval`.

> [!TIP]
> **Einfache Konfiguration**: Alle untenstehenden Parameter lassen sich bequem über die Web UI (⚙️ Alerting-Konfiguration) einstellen, wenn beide Tools laufen, statt die JSON-Dateien manuell zu bearbeiten.

| Parameter | Beschreibung |
|-----------|-------------|
| `ntfy_topic` | **Konfigurieren um Push-Benachrichtigungen zu aktivieren** (z.B. "meine-alerts"). Leer lassen um externe Benachrichtigungen zu deaktivieren. Beide Felder – `ntfy_topic` und `ntfy_url` – müssen gesetzt sein damit Benachrichtigungen aktiv sind |
| `ntfy_token` | Optional. Bearer Token für private ntfy-Instanzen |
| `ntfy_url` | ntfy Server URL (default: `https://ntfy.sh`). Muss zusammen mit `ntfy_topic` gesetzt sein damit Push-Benachrichtigungen funktionieren |
| `heartbeat_url` | Optionale HTTP(S) GET Ping-URL, die aufgerufen wird wenn **keine Alerts erkannt wurden** (Success-Ping). Ist nur dieses Feld gesetzt und es gibt Alerts, wird kein Ping gesendet — der Timeout signalisiert das Problem. Wird auch übersprungen wenn ntfy-Versand fehlschlug (damit der Timeout weiterhin das Problem signalisiert). Schlägt der Ping selbst fehl, wird ein urgenter Alert via ntfy gesendet. **Uptime Kuma (Push-Monitor):** die im Monitor angezeigte URL mit `?status=up&msg=OK&ping=` verwenden |
| `heartbeat_fail_url` | Optionale HTTP(S) GET Ping-URL, die aufgerufen wird wenn **Alerts erkannt wurden** (Fail-Ping). Wird auch angepingt wenn ntfy-Versand fehlschlug — so erhält ein externes Monitoring-Tool ein aktives Fehlersignal auch wenn Push-Delivery kaputt ist. Kann mit `heartbeat_url` für explizites Success/Fail-Signalling kombiniert werden. **Uptime Kuma:** gleiche URL und gleicher Token wie bei `heartbeat_url`, aber mit `?status=down&msg=PROBLEM&ping=` |
| `ignored_groups` | Liste von Backup-Gruppen (Datastore, Namespace, Typ, ID), für die keine Alerts generiert werden sollen. Jeder Eintrag kann optional `expires_at` (ISO 8601) für zeitlich befristete Ignorierungen enthalten |
| `storage_warn_percent` | Speicher-Warnung ab diesem Prozentsatz |
| `storage_crit_percent` | Speicher-Kritisch ab diesem Prozentsatz |
| `gc_max_age_hours` | GC gilt als überfällig nach X Stunden |
| `verification_max_age_days` | Verification gilt als überfällig nach X Tagen |
| `replication_stale_multiplier` | Multiplikator, der auf das Replikations-Intervall angewendet wird, um den „Replication Stale"-Schwellwert zu bilden. Muss > 1.0 sein (sonst würde ein Alert bei jedem Intervall feuern). Standard: `2.0`. In der Web UI unter **Thresholds** konfigurierbar |
| `replication_stale_grace_minutes` | Nicht-negativer Puffer, der zum Replikations-Intervall hinzugerechnet wird, bevor der Stale-Schwellwert greift. Finaler Schwellwert: `max(interval + grace, interval × multiplier)`. Standard: `30` |
| `notification_priorities.warning` | ntfy-Priorität für Warning-Tier-Alerts (Standard: `4` = high). Gilt für: GC failed/overdue/never ran, Host offline, verpasste Backups, Storage Warning, Replication stale, Immutable Disable pending, Snapshots unerwartet entfernt. Wenn `schedule_learning.downgrade_when_offschedule` aktiviert ist und am selben Tag ein Off-Schedule-Snapshot existiert, werden Missed-Backup-Alerts stattdessen auf Priorität `3` herabgestuft |
| `notification_priorities.critical` | ntfy-Priorität für Critical-Tier-Alerts (Standard: `5` = urgent). Gilt für: Storage Critical, Verification failed, All Backups Gone, API unreachable, Heartbeat failed |
| `notification_priorities.per_alert` | Optionales Objekt für individuelle Prioritäts-Overrides pro Alert-Typ. Schlüssel entsprechen dem Alert-Typ (z. B. `"gc_failed"`, `"verification_overdue"`, `"all_backups_gone"`). Wert `1`-`5` zum Überschreiben, `"ignore"` zum vollständigen Unterdrücken dieses Alert-Typs; weglassen oder `null` um auf den Tier-Default zurückzufallen. Konfigurierbar über **Per-Alert Priority Overrides** in der Web UI |
| `quiet_hours.enabled` | Quiet Hours aktivieren (true/false) |
| `quiet_hours.min_priority` | Nur Alerts ab dieser Priorität während Quiet Hours senden |
| `schedule_learning.enabled` | Lernende Backup-Fenster-Erkennung aktivieren |
| `schedule_learning.timezone` | Zeitzone für die Schedule-Erkennung. `local` oder eine IANA-Zeitzone wie `Europe/Berlin` |
| `schedule_learning.history_window_days` | Wie viele Tage Snapshot-Historie für das Lernen berücksichtigt werden |
| `schedule_learning.min_occurrences` | Benötigte passende Beobachtungen pro Wochentag/Zeit-Slot, bevor er aktiv wird |
| `schedule_learning.time_tolerance_minutes` | Erlaubte zeitliche Abweichung in Minuten für das Lernen und Matchen. Standard: `30` |
| `schedule_learning.due_grace_minutes` | Wie lange ein gelerntes Backup-Fenster verspätet sein darf, bevor ein Alert erzeugt wird. Standard: `30` |
| `schedule_learning.stale_after_days` | Zusätzliche Tage über die normale wöchentliche Slot-Kadenz hinaus, bevor ein gelernter Slot als veraltet gilt |
| `schedule_learning.snapshot_retention_count` | Wie viele der neuesten Snapshots pro Backup-Gruppe im State gespeichert **und im Backup-Browser angezeigt** werden (Standard: 50). Wird für Schedule-Learning und Snapshot-Verlust-Erkennung verwendet — bei Gruppen mit mehr täglichen Backups als dem aktuellen Wert erhöhen |
| `schedule_learning.observed_snapshot_history_max` | Längerfristige, pro Backup-Gruppe gehaltene Snapshot-Historie für die Schedule-Inferenz (Standard: 1000). Höhere Werte geben dem Schedule-Learning mehr Datenbasis, erhöhen aber die State-Größe |
| `schedule_learning.downgrade_when_offschedule` | Wenn `true` (Standard), werden Missed-Backup-Alerts bei bereits vorhandenem Off-Schedule-Snapshot am selben Tag von Priorität `4` auf `3` herabgestuft und weitere Alerts für denselben verpassten Lauf bis zum nächsten erwarteten Backup unterdrückt |
| `alert_cooldown_minutes` | Mindestzeit zwischen wiederholten Alerts gleichen Typs |
| `daemon_interval_seconds` | Wie oft der Daemon nach Problemen sucht im Daemon-Modus (`--daemon`, `--daemon 0` oder Docker-Container, Sekunden, Standard: 1800). Ein positiver CLI-Wert wie `--daemon 600` überschreibt diese Einstellung. In der Web UI unter **Daemon Interval (minutes)** konfigurierbar — die Umrechnung erfolgt automatisch. |
| `storage_history.raw_retention_days` | Wie lange rohe Storage-Samples gehalten werden, bevor sie in den stündlichen Tier promotet werden (Standard: `7`). Werden bei jedem Alerting-Daemon-Lauf gesammelt |
| `storage_history.hourly_retention_days` | Wie lange stündliche Mediane gehalten werden, bevor sie in den 6-stündlichen Tier promotet werden (Standard: `30`) |
| `storage_history.sixhour_retention_days` | Wie lange 6-stündliche Mediane gehalten werden, bevor sie in den täglichen Tier promotet werden (Standard: `90`) |
| `storage_history.daily_retention_days` | Retention für den täglichen Tier. `null` (Standard) behält tägliche Mediane dauerhaft; sonst ein positiver Integer in Tagen |
| `storage_history.min_sample_interval_seconds` | Mindestabstand zwischen Rohsamples; Dedup bei schnellen Daemon-Reruns (Standard: `300`, Minimum `60`) |
| `storage_history.rescale_history_max_entries` | Maximale Anzahl pro Datastore gespeicherter Plan-Rescale-Events (werden als Marker im Usage-History-Chart dargestellt, Standard: `1000`). Alle `storage_history.*`-Werte sind in der Web UI im Settings-Tab **Usage History** konfigurierbar |
| `pbs_backfill.enabled` | Einmaligen Import der nativen PBS-RRD-Nutzungshistorie beim ersten erfolgreichen Poll oder über **Reimport history** in der Web UI aktivieren (Standard: `true`) |
| `pbs_backfill.timeframes` | Abzurufende PBS-RRD-Zeiträume (Standard: `["day", "month", "year", "decade"]`; gültig: `hour`, `day`, `week`, `month`, `year`, `decade`) |
| `pbs_backfill.cf` | PBS-RRD-Konsolidierungsfunktion (`AVERAGE` oder `MAX`, Standard: `AVERAGE`) |
| `status_feed.enabled` | Anreicherung der Alerts mit Kontext aus dem remote-backups.com-Status-Feed aktivieren (Standard: `true`). Wenn deaktiviert, finden keine Fetches statt und Alerts werden unverändert versendet |
| `status_feed.url` | URL des JSON-Status-Feeds (Standard: `https://status.remote-backups.com/index.json`). Muss eine `http://`- oder `https://`-URL sein, max. 2048 Zeichen |
| `status_feed.cache_minutes` | Wie lange ein erfolgreich geholter Feed prozessintern gecached wird, bevor er erneut geladen wird. Bereich `1`–`1440`, Standard: `10` |
| `status_feed.lookback_minutes` | Wie weit zurück (ab Alert-Zeitpunkt) ein bereits behobener Incident noch als „möglicherweise verwandt" gilt und an einen Alert angehängt wird. Bereich `5`–`10080`, Standard: `120` |
| `status_feed.default_host` | Globaler Fallback-Host für das Status-Feed-Matching (z. B. `dus1-1.pbs-host.de`). Leer bedeutet: kein Match, es sei denn `host_overrides` liefert einen. Max. 253 Zeichen |
| `host_overrides` | Liste von `{datastore_id, namespace, host}`-Einträgen, die den Host für das Status-Feed-Matching überschreiben. Leerer `namespace` gilt für den gesamten Datastore; der spezifischste Treffer gewinnt. Einträge müssen pro `(datastore_id, namespace)`-Paar eindeutig sein. In der Web UI im Settings-Tab **Status Feed** konfigurierbar |
| `sources` | Optionale Liste von Datastore-Quellen (`type: "remote_backups"` oder `"pbs"`). Leer `[]` lassen, um das Top-Level-Feld `api_base` als implizite Cloud-Quelle zu nutzen. In der Web UI unter **Settings → Sources** konfigurierbar — siehe [docs/pbs_source.md](docs/pbs_source.md) |
| `sync_links` | Optionale deklarative Push-Sync-Links zwischen einem Quell-Datastore (typischerweise ein lokaler PBS) und einem Ziel-Datastore (typischerweise ein `remote-backups.com`-Cloud-Datastore). Jeder Eintrag pinnt Push-Zeitplan, Grace-Fenster, Group-Filter und optional eine PBS-`/config/sync`-Job-ID. In der Web UI unter **Settings → Push Links** konfigurierbar — vollständige Feldreferenz und Alert-Katalog: [docs/sync_links.md](docs/sync_links.md) |

Folgende Werte können auch als Umgebungsvariablen gesetzt werden (in `.env` oder der Shell):

| Umgebungsvariable | Beschreibung |
|-------------------|--------------|
| `API_KEY` | Monitoring-API-Token für `remote-backups.com`-Cloud-Quellen (erforderlich bei Cloud-Datastores; lokale PBS-Quellen nutzen ihr konfiguriertes `token_env`, z. B. `PBS_HOME_TOKEN`). |
| `ALERTING_DATA_DIR` | Überschreibt das Verzeichnis, in dem `config.json`, `state.json` und `group_rules.json` gespeichert werden. Standard: das `alerting/`-Verzeichnis des Scripts. Kann in `.env` oder in der Shell gesetzt werden. In Docker-Containern wird dieser Wert automatisch gesetzt (`/app/data`). |
| `NTFY_TOKEN` | Überschreibt den `ntfy_token` aus `config.json`. Dieser Weg ist dem Speichern des Tokens auf der Festplatte vorzuziehen (z. B. `NTFY_TOKEN=tk_yoursecrettoken`). |

</details>

<details>
<summary><strong>Alert-Prioritäten (ntfy)</strong></summary>

Jeder Alert-Typ hat eine **Basis-Priorität**, die seinen Severity-Tier bestimmt. Die Tier-Priorität wird dann anhand von `notification_priorities.warning` / `.critical` angewendet (Defaults: 4 = high, 5 = urgent). Einzelne Alert-Typen können unabhängig über `notification_priorities.per_alert` oder die **Per-Alert Priority Overrides** in der Web UI überschrieben werden.

| Basis | Tier | Alert-Typen |
|-------|------|-------------|
| 5 → critical | Standard: 5 (urgent) | Storage ≥ Crit%, Verification failed, All Backups Gone, API unreachable, Heartbeat failed |
| 4 → warning | Standard: 4 (high) | GC failed, Host offline, verpasstes Backup-Fenster/-Intervall, Replication stale/never synced, Immutable Disable pending, Snapshots unerwartet entfernt, Push Sync Missed, Push Group Missing, Push Sync Failed |
| 3 (kein Tier-Mapping) | bleibt 3 (default) | Storage ≥ Warn%, GC overdue/never ran, Verification overdue/never ran |

Wenn `schedule_learning.downgrade_when_offschedule` aktiviert ist, werden Alerts für verpasste Backup-Fenster/-Intervalle mit Priorität `3` gesendet und vorübergehend bis zum nächsten erwarteten Backup-Zeitpunkt unterdrückt, sobald am selben Tag bereits ein Off-Schedule-Snapshot erkannt wurde.

> **Per-Alert-Overrides** (z. B. `"gc_never_ran": 2`) haben Vorrang vor Basis-Priorität und Tier-Defaults. Schlüssel auf `"ignore"` setzen um den Alert-Typ vollständig zu unterdrücken; auf `null` setzen oder weglassen um auf das Tier-Verhalten zurückzufallen.

**Gültige per_alert-Schlüssel:** `gc_failed`, `gc_never_ran`, `gc_overdue`, `verification_failed`, `verification_never_ran`, `verification_overdue`, `storage_warning`, `storage_critical`, `all_backups_gone`, `snapshots_unexpectedly_removed`, `missed_backup_window`, `missed_backup_interval`, `host_offline`, `api_unreachable`, `api_unhealthy`, `monitoring_api_error`, `heartbeat_failed`, `ntfy_delivery_failed`, `immutable_disable_pending`, `replication_never_synced`, `replication_stale`, `push_sync_missed`, `push_group_missing`, `push_sync_failed`

</details>

---

## Weiterführende Informationen

<details>
<summary><strong>API-Limitierungen</strong></summary>

Die Monitoring API ist read-only. Sie liefert inzwischen live PBS-Namespaces, Backup-Gruppen und Snapshots, aber Folgendes ist darüber weiterhin **nicht** verfügbar:

- Ob ein Snapshot aus einem automatischen oder manuellen Lauf stammt
- Konfigurierte Backup-Schedules oder -Frequenzen pro Gruppe
- I/O-Graphen oder langfristige Zeitreihen-Daten

Per-Snapshot-Verification-Status wird in der Web UI angezeigt, wenn die
Backup-Inventar-Antwort ihn enthält. Das Alerting bewertet weiterhin den
Datastore-weiten Verification-Status und gelernte Backup-Fenster, nicht den
Per-Snapshot-Status als Schedule-Signal.

Das Alerting persistiert deshalb jetzt die Backup-Browser-Daten pro Namespace und Gruppe und lernt daraus konservative Wochentag-/Zeit-Slots oder kurze Intervalle. Aktuell kann das Backup-Alerting erkennen:
- ✅ Ob alle sichtbaren PBS-Backups verschwunden sind
- ✅ Ob die Snapshot-Anzahl einer Gruppe unter die `keep_last`-Policy fällt (unerwartete Löschung)
- ✅ Ob ein gelerntes wiederkehrendes Backup-Fenster für eine bestimmte Backup-Gruppe verpasst wurde
- ✅ Häufige wiederkehrende Backups wie alle 2 Stunden per Intervall-Erkennung — mit optionaler fester Ankerzeit für ausgerichtete Slot-Erkennung (z. B. `06:00` + alle 2 h → 06:00, 08:00, 10:00 …)
- ✅ Täglich wiederkehrende Backups als eigener editierbarer Schedule-Typ
- ✅ Off-Schedule-Snapshots am selben Tag als Kontext, ohne sie als Beweis für einen erfolgreichen geplanten Lauf zu werten
- ❌ Komplexere Rhythmen wie monatliche, zweiwöchentliche oder wirklich unregelmäßige Schedules

</details>

<details>
<summary><strong>Genutzte Endpoints</strong></summary>

| Endpoint | Auth | Beschreibung |
|----------|------|-------------|
| `GET /monitoring/v1/datastores` | Bearer | Alle Datastores mit Live-Metriken |
| `GET /monitoring/v1/datastores/{id}` | Bearer | Detail inkl. Prune, Autoscaling, Replication |
| `GET /monitoring/v1/datastores/{id}/backups` | Bearer | Namespace-aware PBS-Backup-Inventar |
| `GET /monitoring/v1/datastores/{id}/backups/rsync` | Bearer | rsync-Backup-Daten (Web UI) |
| `GET /monitoring/v1/datastores/{id}/backups/sftp` | Bearer | SFTP-Backup-Daten (Web UI) |
| `GET /monitoring/v1/datastores/{id}/backups/zfs-recv` | Bearer | ZFS-recv-Backup-Daten (Web UI) |
| `GET /monitoring/v1/datastores/{id}/rescale-log` | Bearer | Resize-Historie |
| `GET /health` | — | Plattform-Gesundheit |
| `GET /public/total-storage` | — | Gesamtspeicher Plattform |
| `GET /public/backups-30-days` | — | Backup-Count Plattform (30 Tage) |
| `GET /public/traffic-30-days` | — | Traffic Plattform (30 Tage) |

</details>

<details>
<summary><strong>Projektstruktur</strong></summary>

```
PBS_monitor/
├── .dockerignore                   # Docker-Build-Ausschlüsse
├── .env.example                    # Vorlage für Umgebungsvariablen
├── .gitignore
├── docker-compose.yml              # Docker-Compose-Deployment
├── pyproject.toml                  # Ruff- & Pytest-Konfiguration
├── VERSION                         # Aktuelle Release-Version
├── LICENSE
├── README.md                       # Englische Dokumentation
├── README_DE.md                    # Deutsche Dokumentation
├── .github/
│   └── workflows/
│       ├── ci.yml                  # CI: Lint, Tests, Docker-Build, Trivy, Smoke-Test
│       └── docker-publish.yml      # CI/CD: Docker-Images bauen und veröffentlichen
├── docker/                         # Docker-Deployment- & QA-Compose-Dateien
│   ├── docker-compose.qa.yml       # QA-Compose (demo- / live- / pbs-e2e-Profile)
│   ├── entrypoint.sh               # Non-Root-Container-Entrypoint
│   ├── quick-deploy.sh             # Ein-Befehl-Deploy-Script
│   ├── alerting/
│   │   └── Dockerfile
│   └── webui/
│       └── Dockerfile
├── docs/                           # Technische Modul- & Workflow-Dokumentation
│   ├── architecture.md
│   ├── alerting_monitor.md
│   ├── alerting_normalization.md
│   ├── alerting_notification.md
│   ├── alerting_schedule.md
│   ├── pbs_source.md
│   ├── release_process.md
│   ├── sync_links.md
│   ├── webui_alerting_ui.md
│   ├── webui_app.md
│   └── webui_utils.md
├── screenshots/                    # UI-Screenshots & animierte Demo-GIFs
│   └── demos/                      # Workflow-GIFs für dieses README
├── tests/                          # Automatisierte Unit-, UI-E2E- & Live-Suites
│   ├── conftest.py
│   ├── test_*.py                   # Unit- & Integrationstests
│   ├── ui/                         # Playwright UI/E2E-Suite (`pytest -m ui`)
│   ├── live/                       # Read-only Live-Smoke-Suite (`pytest -m live`)
│   ├── qa/                         # Demo-Mock-Server, Seeder & Media-Capture
│   ├── e2e/pbs/                    # Ephemerer PBS-Testcontainer
│   ├── requirements.txt
│   └── requirements-ui.txt         # Optionale Playwright-Abhängigkeit für UI/Media-QA
├── webui/                          # Tool 1: Web Dashboard
│   ├── app.py                      # Flask Server (Routen, Session-Handling)
│   ├── alerting_ui.py              # Alerting-bezogene UI-Routen und Hilfsfunktionen
│   ├── normalizers.py              # Eingabe-Normalisierungshilfsfunktionen
│   ├── validators.py               # Eingabeprüfung und SSRF-Schutz
│   ├── requirements.txt
│   ├── static/
│   │   ├── css/source-badges.css   # Styles für Cloud-/Lokal-Quellen-Badges
│   │   ├── favicon.png
│   │   └── js/dashboard.js         # Dashboard-JavaScript
│   └── templates/
│       ├── index.html              # Single-Page Dashboard
│       └── login.html              # Login-Seite (bei gesetztem WEBUI_PASSWORD)
└── alerting/                       # Tool 2: Monitoring + Alerting
    ├── monitor.py                  # Haupt-Monitoring-Script (Einstiegspunkt)
    ├── normalization.py            # Datennormalisierungs-Hilfsfunktionen
    ├── notification.py             # ntfy-Benachrichtigungs-Versand
    ├── schedule.py                 # Schedule-Learning und Missed-Backup-Erkennung
    ├── status_feed.py              # Status-Feed-Enrichment (remote-backups.com)
    ├── sync_links.py               # Push-Sync-Link-Auswertung (PBS → Cloud)
    ├── sources/                    # Quellen-Adapter (remote_backups & lokaler PBS)
    │   ├── base.py
    │   ├── pbs.py                  # Lokaler PBS REST-API-Adapter
    │   ├── pbs_calendar.py         # PBS-Schedule-Expression-Parser
    │   ├── pbs_rrd.py              # PBS-RRD-Verlaufshistorien-Backfill
    │   ├── registry.py             # Quellen-Konfig & Adapter-Builder
    │   └── remote_backups.py       # remote-backups.com Monitoring-API-Adapter
    ├── requirements.txt
    ├── config.json.example         # Vorlage für Alerting-Konfiguration
    ├── config.json                 # Lokale Konfig (gitignored)
    ├── group_rules.json            # Lokale Gruppenregeln (gitignored, auto-generiert)
    ├── state.json                  # Runtime-State (gitignored, auto-generiert)
    └── notification_log.json       # Benachrichtigungs-History (gitignored, auto-generiert)
```

</details>

---

## Kontakt

Bei Fragen, Anregungen oder Problemen mit diesem Projekt kannst du mich gern kontaktieren:

📧 **E-Mail:** [maschkef-git@pm.me](mailto:maschkef-git@pm.me)

---

## Lizenz

Dieses Projekt ist unter der MIT-Lizenz lizenziert – siehe die [LICENSE](LICENSE) Datei für Details.
