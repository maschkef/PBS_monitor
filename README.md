# PBS Monitor

> **[Deutsche Version](README_DE.md)**

Monitoring tools for [remote-backups.com](https://remote-backups.com) cloud datastores and local/self-hosted Proxmox Backup Server (PBS) instances — usable side-by-side or standalone. The Web UI also displays rsync, SFTP, and ZFS-recv backup data for remote-backups.com datastores when available; automated alerting evaluates PBS datastores across both cloud and local sources.

Two independent tools:

1. **Web UI** — Dark/Light dashboard for ad-hoc status checks, backup browsing, and usage charts across all configured sources
2. **Alerting** — Automated monitoring with push notifications via [ntfy](https://ntfy.sh) and optional heartbeat pings

The Web UI can surface the same alert conditions visually, but the alerting
script remains fully standalone and is intended to run independently via cron,
systemd, or Docker.

**Integration**: When both tools are active, the Web UI can be used to configure
the alerting system (sources, schedules, thresholds, ignored groups, ntfy settings) through
a web interface instead of manually editing configuration files.

Both use the [Monitoring API](https://api.remote-backups.com/reference#tag/monitoring-datastores) from remote-backups.com and/or the native Proxmox Backup Server API.

![Python](https://img.shields.io/badge/python-3.11+-green)
![Docker](https://img.shields.io/badge/docker-available-blue)

![Dashboard overview](screenshots/02_overview-dark.png)

<details>
<summary>☀️ Light Mode preview</summary>

![Dashboard overview (Light Mode)](screenshots/03_overview-light.png)

</details>

> [!TIP]  
> **🐳 Docker deployment:** Docker support is available and has been tested on my system.
> 
> **Quick start:**
> ```bash
> # Option 1: One-command deployment
> wget -qO quick-deploy.sh https://raw.githubusercontent.com/maschkef/PBS_monitor/main/docker/quick-deploy.sh && bash quick-deploy.sh
> 
> # Option 2: Traditional docker-compose workflow
> mkdir pbs-monitor && cd pbs-monitor
> wget https://raw.githubusercontent.com/maschkef/PBS_monitor/main/docker-compose.yml
> wget https://raw.githubusercontent.com/maschkef/PBS_monitor/main/.env.example -O .env
> nano .env  # Edit and set your API_KEY
> docker compose up -d
> 
> # Access the Web UI at http://localhost:5111
> ```
> 
> See release assets for documentation: [Latest Release](https://github.com/maschkef/PBS_monitor/releases/latest)

> [!NOTE]
> This project is not affiliated with, maintained, or endorsed by remote-backups.com.

---

## Prerequisites

**For Docker deployment (recommended):**
- Docker and Docker Compose

**For manual installation:**
- Python 3.11+

**General:**
- At least one datastore source:
  - A [remote-backups.com](https://remote-backups.com) account with a Monitoring API token (generate at [Dashboard → Settings → Security](https://dashboard.remote-backups.com/settings/security)), **and/or**
  - A local Proxmox Backup Server with an API token (`Datastore.Audit` + `Sys.Audit`)

## Setup

```bash
git clone https://github.com/maschkef/PBS_monitor
cd PBS_monitor

# Configure API key
cp .env.example .env
nano .env  # Edit and set your API_KEY

# Create and activate a virtual environment
python3 -m venv .venv
source .venv/bin/activate
pip install -r webui/requirements.txt -r alerting/requirements.txt
```

### Adding a local PBS source

PBS Monitor can watch a locally-reachable Proxmox Backup Server in addition to the `remote-backups.com` cloud — or on its own. Both source types coexist in `alerting/config.json` under `sources: []`:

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

Then add the token to `.env` (format `USER@REALM!TOKENID:SECRET`, generated in the PBS UI under *Configuration → Access Control → API Token*, with `Datastore.Audit` + `Sys.Audit` on `/` + Propagate):

```bash
PBS_HOME_TOKEN=root@pam!monitor:xxxxxxxx-xxxx-xxxx-xxxx-xxxxxxxxxxxx
```

Restart the alerting daemon / web UI after editing `.env`. For self-signed TLS certificates, pin the SHA-256 fingerprint via the `fingerprint` field — see [docs/pbs_source.md](docs/pbs_source.md) for full details. The web UI's **Settings → Sources** tab offers the same configuration visually without hand-editing JSON, shows whether each referenced environment variable is set (`✓ API_KEY set` / `✓ PBS_HOMELAB_TOKEN set`), and includes a 4-step live connection test (**Settings**, **API reachable**, **Credentials & permissions**, **Datastore discovery**):

![Sources settings](screenshots/15_settings-sources.png)

<details>
<summary>🎬 Watch live source connection test</summary>

![Source connection test demo](screenshots/demos/sources_connection_test.gif)

</details>

---

## Tool 1: Web UI

A graphical dashboard to check the status of all datastores at a glance.

### Start

```bash
# From the repository root, with the virtual environment activated
python -m webui.app
```

Open the dashboard: [http://127.0.0.1:5111](http://127.0.0.1:5111)

> **Production note:** By default the app is served by [Waitress](https://docs.pylonsproject.org/projects/waitress/) (included in `requirements.txt`), which avoids the Flask development-server warning. Set `FLASK_DEBUG=1` in `.env` to switch back to the Flask dev server with auto-reload.

<details>
<summary><strong>Features</strong></summary>

- **Multi-source dashboard** — displays `remote-backups.com` cloud datastores (cloud icon badge) and local PBS instances (server icon badge) in one unified view, with per-source error isolation
- **Storage gauge** with color coding (green < 80% < yellow < 90% < red)
- **GC & verification status** as badges with timestamps (last run, next scheduled)
- **Retention policy** — overview of prune configuration (keep last/hourly/daily/weekly/monthly/yearly)
- **Autoscaling configuration** — thresholds and mode
- **Light / Dark Mode** — automatically adapts to your system theme, with a manual toggle (🌓) available in the header
- **Immutable backup & replication status**
- **Backup browser** — explore PBS namespaces, backup groups, individual snapshots, and other protocols (rsync, sftp, zfs-recv) directly in the UI; each snapshot shows its size, file count, and verification status (`✓ verified` / verify failed / unverified)

  <details>
  <summary>Show screenshot & demo</summary>

  ![Backup browser](screenshots/05_backup-browser.png)
  ![Backup browser and status feed demo](screenshots/demos/backup_browser_and_status.gif)

  </details>

- **Alerting configuration** — when the alerting component is active, the Web UI provides a complete interface to configure all alerting settings: sources, schedules, thresholds, ignored groups, ntfy settings, quiet hours, notification priorities, and more
- **Editable group schedules** — learned schedules can be reviewed, edited, and locked from the Web UI; interval schedules support an optional anchor start time (e.g. `06:00` → backups expected at 06:00, 08:00, 10:00 …)
- **Next backup indicator** — each backup group in the alerting panel shows the calculated next expected backup time based on the active schedule
- **Ignored groups** — mute alerts for specific backup groups directly via the web interface; ignored groups are shown in a collapsible list and can be re-activated (Unignore) at any time
- **Usage history chart & PBS RRD backfill** — per-datastore line chart with a left % axis and a right SI-byte axis, polylines for used %, used bytes and total bytes (reference line), interactive tooltip with vertical crosshair snapped to the nearest sample, and a range selector (7d / 30d / 90d / 365d / all). **Drag inside the chart** to zoom into a custom time window (shown in the meta line with a reset button); **click a legend entry** to toggle individual series on or off (used %, data points, used bytes, total bytes, backfill, warn/crit thresholds — data points hidden by default). The alerting daemon persists tiered samples to state (raw → hourly → 6-hourly → daily via median aggregation) so history grows well beyond the API's live window; for local PBS sources, the first monitor run (or the **Reimport history** button in the chart header) also backfills historical usage from PBS's native RRD data (`day`/`month`/`year`/`decade`), shown as dashed `Backfill (PBS RRD)` segments alongside solid polled samples. Retention and sampling are configurable in the **Usage History** settings tab

  <details>
  <summary>Show screenshot & interactive zoom demo</summary>

  ![Usage history chart](screenshots/06_usage-history-chart.png)
  ![Usage history zoom demo](screenshots/demos/usage_history_zoom.gif)

  </details>

- **Rescale history** — timeline of autoscaling events and manual resizes with configurable range (7d / 14d / 30d / 90d / 365d / all, default 30d); the alerting daemon merges new events into local state so on-chart markers persist beyond the API's ~30-day window
- **Notification log** — persistent history of all sent alerts (and test notifications); view, clear, or delete individual rows via the **📋 Log** button in the header

  <details>
  <summary>Show screenshot</summary>

  ![Notification log](screenshots/07_notification-log.png)

  </details>

- **About tab** — shows current running version and environment (Docker/Native), with a manual GitHub release update check

  <details>
  <summary>Show screenshot</summary>

  ![About tab](screenshots/17_settings-about.png)

  </details>

- **Visual alerting** — current alert conditions, acknowledgement controls, and learned backup windows directly in the dashboard
- **Platform status integration** — footer links to remote-backups.com and the public status page; the footer **Status Feed** link (or clicking the amber incident banner above the dashboard) opens a modal with the latest incidents and maintenances from `status.remote-backups.com` (aggregate status pill, ongoing/resolved and incident/maintenance badges, affected-host chips, and an **Only my hosts** filter driven by the configured host overrides). An amber banner appears above the dashboard when the aggregate platform state is not operational or when a configured host is caught in an open incident

  <details>
  <summary>Show screenshot</summary>

  ![Status feed modal](screenshots/08_status-feed.png)

  </details>
- **Platform stats** — total storage, backup count and traffic across the platform
- **Two-tier refresh** — the **⟳ Refresh** button performs a full reload (all data including rescale-log, backup inventory, and platform stats); the **Auto-Refresh** timer runs a lightweight update that only fetches frequently-changing data (storage metrics, GC/verification timestamps, replication sync times, alerting state). This reduces API calls during auto-refresh from ~22+ to ~4 for a typical three-datastore account. Hover over each button or control for a tooltip describing what is and isn't refreshed.
- **Auto-Refresh** toggle with configurable intervals from 5 to 30 minutes, defaulting to 10 minutes
- **Health assessment** per datastore (healthy / warning / critical)

</details>

<details>
<summary><strong>Authentication</strong></summary>

The Web UI is open by default. To protect it with a password, set `WEBUI_PASSWORD` in `.env`:

```ini
WEBUI_PASSWORD=your-secure-password
# Optional, for stable sessions across restarts:
# Enter any long random text. If left empty, a key is generated automatically at startup (sessions are lost on restart).
WEBUI_SECRET_KEY=
```

When `WEBUI_PASSWORD` is set, the dashboard redirects unauthenticated visitors to a login page. Leave it empty if authentication is handled at the network edge (e.g. Traefik + OAuth2 proxy).

![Login page](screenshots/01_login.png)

</details>

<details>
<summary><strong>Environment Variables</strong></summary>

The following variables can be set in `.env`:

| Variable | Default | Description |
|----------|---------|-------------|
| `WEBUI_PASSWORD` | *(empty)* | Dashboard password. Leave empty to disable authentication |
| `WEBUI_SECRET_KEY` | *(auto-generated)* | Flask session signing key. Auto-generated at startup if unset (sessions invalidated on restart) |
| `WEBUI_PORT` | `5111` | Port the web server listens on |
| `WEBUI_HOST` | `127.0.0.1` | Bind address. Set to `0.0.0.0` to expose on all interfaces |
| `WEBUI_READ_ONLY` | `0` | Set to `1` to disable all write operations (config edits, rule changes, ignore-group, live test) |
| `FLASK_DEBUG` | `0` | Set to `1` to enable Flask debug mode. Do **not** use in production |
| `WEBUI_SECURE_COOKIES` | `0` | Set to `1` to add the `Secure` flag to session cookies. Enable when the dashboard is served over HTTPS (e.g., behind a TLS-terminating reverse proxy) |
| `WEBUI_HIDE_SERVER_PATHS` | `0` | Set to `1` to omit server-side file system paths from the `/api/webui/info` endpoint (alerting data directory, Python executable). Recommended when the dashboard is publicly reachable |
| `WEBUI_PROXY_COUNT` | `0` | Number of trusted reverse proxy hops in front of Flask. When non-zero, Flask reads the real client IP from `X-Real-IP` (set by Traefik by default) or from `X-Forwarded-For`. Set to the number of proxies you control, e.g. `1` for a single Traefik, `2` for nginx → Traefik → Flask |
| `WEBUI_CSP` | *(built-in policy)* | Optional override for the `Content-Security-Policy` response header. Only set this when a reverse proxy or embedding setup requires a custom policy |

> [!TIP]
> **Reverse proxy setup:** Set `WEBUI_PROXY_COUNT` to the number of proxy hops you control. When set, Flask first checks `X-Real-IP` (which Traefik sets directly to the client IP) and falls back to `X-Forwarded-For`. This ensures rate-limiting and login audit logs always show the real client IP. Also enable `WEBUI_SECURE_COOKIES=1` when TLS is terminated by the proxy (e.g. Traefik).

</details>

<details>
<summary><strong>Dashboard Sections</strong></summary>

Each datastore is displayed as a card with four sections:

| Section | Content |
|---------|---------|
| **Storage** | Usage in %, used/free in GB, backup count |
| **Jobs** | GC status and verification status with timestamps |
| **Retention** | Prune schedule and keep values overview |
| **Features** | Autoscaling, immutable backups, replication |

</details>

---

## Tool 2: Alerting

A monitoring script that periodically checks datastore health and sends push notifications via [ntfy](https://ntfy.sh) when problems are detected.

This script is intentionally independent of the Web UI so it can run on its own
on a server via cron.

![Alerting overview](screenshots/04_alerting-panel.png)

*Visual Alerting panel showing active and acknowledged alerts, learned/locked group schedules, ignored groups, and the local PBS datastore card below.*

### Setup

If you start the dashboard or the alerting script without a configuration file, a default configuration will be created automatically, which you can then edit in the Web UI or directly in the file.

### Usage

```bash
# Single check
python -m alerting.monitor

# Daemon mode (uses daemon_interval_seconds from config)
python -m alerting.monitor --daemon

# Daemon mode with an explicit override (every 30 minutes)
python -m alerting.monitor --daemon 1800
```

<details>
<summary><strong>Features</strong></summary>

- **Multi-source monitoring & PBS RRD backfill** — checks both `remote-backups.com` cloud datastores and local Proxmox Backup Server instances; imports native PBS RRD history on the first cycle so charts start populated
- **Alert acknowledgement** — silence known active alerts directly in the Visual Alerting panel with an expiry or until-resolved condition and optional note (`Acknowledge` / `Unacknowledge`); acknowledged alerts remain visible with an `Acknowledged (expires in ...)` badge and are excluded from external heartbeat-fail pings
- **Storage monitoring** — warning at 80%, critical at 90%
- **GC monitoring** — alert on failure or when overdue (> 36h)
- **Verification monitoring** — alert on failure or overdue (> 14 days)
- **Backup inventory tracking** — collects namespace- and group-level PBS snapshot history for later learned alerting
- **Total loss detection** — immediate alarm when both backup browser and aggregate metrics drop to zero
- **Snapshot disappearance detection** — warns when the number of snapshots for a group drops below what the configured `keep_last` prune policy permits, indicating an unexpected deletion outside of normal pruning
- **Learned backup windows** — derives conservative weekday/time slots per backup group from observed snapshots
- **Missed backup alerts** — warns when a learned backup window is missed while off-schedule manual runs are treated as outliers; optionally downgrades those alerts to normal priority and suppresses repeats until the next expected backup if an off-schedule snapshot already exists the same day
- **Locked group rules** — manual schedules can override learning for specific backup groups; interval schedules accept an optional anchor time (HH:MM) so the expected cadence is aligned to a fixed start instead of the last observed backup
- **Ignored groups** — specific backup groups can be completely excluded from monitoring via UI or configuration files; can be re-enabled from the Web UI at any time
- **Replication lag alerts** — warns when configured replication falls noticeably behind; the threshold is `max(interval + grace, interval × multiplier)` with configurable multiplier (default `2.0`, must be > 1.0) and grace minutes (default `30`)
- **Host offline detection** — alert when the server is unreachable
- **Immutable backup warning** — alert on pending disable request
- **API health check** — verifies platform availability
- **Status feed enrichment** — backup- and API-related alerts are matched against the remote-backups.com JSON status feed and augmented with any currently-open or recently-overlapping incidents affecting the resolved host. The alert host is picked via a three-tier config: `status_feed.default_host` → per-datastore `host_overrides` → per-datastore-plus-namespace `host_overrides`. Configurable in the Web UI **Status Feed** settings tab
- **Quiet hours** — suppress low-priority alerts at night
- **Configurable notification priorities** — set ntfy priority per severity tier (warning / critical) and optionally override it for each individual alert type (e.g. silence "GC Never Ran" independently of other warnings, or set an alert type to `ignore` to suppress it entirely); the same 1–5 scale is used by the Quiet Hours minimum threshold
- **Alert cooldown** — prevents spam for persistent issues
- **Persistent state** — versioned per-group snapshot history retained across runs
- **Notification history log** — every dispatched alert (including test notifications sent from the Web UI) is appended to `notification_log.json`; viewable and clearable from the Web UI 📋 Log panel
- **Push sync links (PBS → cloud)** — declaratively link a local PBS datastore (push source) to a `remote-backups.com` datastore (push target). The monitor suppresses cascaded `Missed Backup Window` alerts on the target, warns per-group when a snapshot that exists on the source is still missing after the push window + grace (`Push Sync Missed` / `Push Group Missing`), and optionally correlates with a real PBS `/config/sync` job for a running-task hold and immediate `Push Sync Failed`. Configurable via **Settings → Push Links**; see [docs/sync_links.md](docs/sync_links.md) for the full reference

![Alerting workflow demo](screenshots/demos/alerting_workflow.gif)

</details>

<details>
<summary><strong>Configuration (Web UI or manual)</strong></summary>

**Option 1: Via Web UI (recommended when using both tools)**

If you're running the Web UI tool (see above), you can configure all alerting settings through the web interface:

1. Start the Web UI from the repository root: `python -m webui.app`
2. Open [http://127.0.0.1:5111](http://127.0.0.1:5111)
3. Click the gear icon (⚙️) to open **Alerting Configuration**
4. Configure push notifications:
   - **ntfy Topic**: Enter your topic name (e.g., "my-pbs-alerts") to enable notifications
   - **ntfy URL**: Usually `https://ntfy.sh` (default)
   - **ntfy Token**: Optional, for private ntfy instances

5. Set alert priorities under **Notifications → Alert Priorities**: the **Warning** and **Critical** tier selectors set the default priority for each severity level. Expand **Per-Alert Priority Overrides** to set an individual priority for specific alert types (e.g. make "All Backups Gone" always urgent, silence "GC Never Ran", or set a type to `ignore` to suppress it completely). The same 1–5 scale applies to **Quiet Hours → Minimum priority to send**.

   ![Notifications & Alert Priorities](screenshots/09_settings-notifications.png)

6. Adjust other settings as needed (thresholds, quiet hours, schedule learning, usage history, status feed, sources, daemon interval, etc.)

   ![Threshold settings](screenshots/10_settings-thresholds.png)
   ![Quiet hours](screenshots/11_settings-quiet-hours.png)
   ![Schedule learning](screenshots/12_settings-schedule-learning.png)

   <details>
   <summary>More settings tabs (Usage History, Status Feed, Sources, About)</summary>

   ![Usage history settings](screenshots/13_settings-history.png)
   ![Status feed settings](screenshots/14_settings-status-feed.png)
   ![Sources settings](screenshots/15_settings-sources.png)
   ![About settings](screenshots/17_settings-about.png)

   </details>

7. Save settings

**Option 2: Manual configuration file editing**

Alternatively, edit `alerting/config.json` directly. See the **Configuration File Reference** dropdown below for all available parameters:

```bash
# Edit alerting/config.json and set at minimum ntfy_topic if you want push notifications
# Set the Monitoring API token separately via API_KEY in the environment or .env
```

</details>

<details>
<summary><strong>Deployment (Cron / Systemd)</strong></summary>

**Cron Job (recommended)**

```bash
# Check every 30 minutes
*/30 * * * * cd /path/to/PBS_monitor && /path/to/PBS_monitor/.venv/bin/python -m alerting.monitor >> /var/log/pbs-monitor.log 2>&1
```

![Cron settings (no Docker)](screenshots/16_settings-cron-no-docker.png)
![Cron settings (Docker)](screenshots/16_settings-cron-docker.png)

**Systemd Service (Alternative for background mode)**

For continuous operation on Linux systems without Docker, a `systemd` service running in daemon mode can be used instead of Cron. Create a file at `/etc/systemd/system/pbs-monitor-alerting.service`:

```ini
[Unit]
Description=PBS Monitor Alerting Daemon
After=network.target

[Service]
Type=simple
User=YOUR_USER
WorkingDirectory=/path/to/PBS_monitor
ExecStart=/path/to/PBS_monitor/.venv/bin/python -m alerting.monitor --daemon
Restart=on-failure
RestartSec=10

[Install]
WantedBy=multi-user.target
```

Then activate it using `sudo systemctl daemon-reload && sudo systemctl enable --now pbs-monitor-alerting.service`.

</details>

<details>
<summary><strong>Configuration File Reference</strong></summary>

When using manual configuration (Option 2 above), the file `alerting/config.json` will be automatically copied from `alerting/config.json.example` on the first run if you don't create it manually:

```json
{
  "_comment_api": "Base URL of the Monitoring API",
  "api_base": "https://api.remote-backups.com",
  
  "_comment_ntfy": "Push notification settings. Configure ntfy_topic to enable external notifications. Leave empty to disable.",
  "ntfy_url": "https://ntfy.sh",
  "ntfy_topic": "",
  "ntfy_token": "",

  "_comment_heartbeat": "Optional HTTP(S) GET ping URLs. heartbeat_url is pinged when no alerts are detected (success). heartbeat_fail_url is pinged when alerts are detected. If only heartbeat_url is set, no ping is sent when alerts exist — the timeout itself signals the problem.",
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
  
  "_comment_priorities": "ntfy priority for outgoing alerts. Range 1–5 (5=urgent, bypasses DND). 'warning' and 'critical' are tier defaults applied by severity. 'per_alert' overrides individual alert types — set to 1-5 to force a priority, set to 'ignore' to suppress, or omit/set null to fall back to the tier default.",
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

  "_comment_storage_history": "Retention and sampling for the per-datastore usage-history chart. Samples are collected by the alerting daemon on each run. Tiered downsampling moves aged samples into coarser buckets: raw → hourly (median per hour) → 6-hourly (median per 6h) → daily (median per day). raw_retention_days: how long raw samples are kept before being promoted to the hourly tier. hourly_retention_days: how long hourly medians are kept before being promoted to 6-hourly. sixhour_retention_days: how long 6-hourly medians are kept before being promoted to daily. daily_retention_days: null = keep daily medians forever, otherwise days to retain. min_sample_interval_seconds: minimum spacing between raw samples (dedup for rapid daemon reruns). rescale_history_max_entries: max number of plan-rescale events (shown as markers on the chart) retained per datastore.",
  "storage_history": {
    "raw_retention_days": 7,
    "hourly_retention_days": 30,
    "sixhour_retention_days": 90,
    "daily_retention_days": null,
    "min_sample_interval_seconds": 300,
    "rescale_history_max_entries": 1000
  },

  "_comment_pbs_backfill": "One-shot import of a PBS datastore's native RRD history on first successful poll (and whenever the 'Reimport history' button is pressed in the Web UI). Fills the usage-history chart with past samples so new PBS sources don't start empty.",
  "pbs_backfill": {
    "enabled": true,
    "timeframes": ["day", "month", "year", "decade"],
    "cf": "AVERAGE"
  },

  "_comment_status_feed": "Enrich backup-/API-related alerts with context from the remote-backups.com status page. When a backup-related alert fires, the daemon fetches the status feed (cached in-process) and appends any currently-open or recently-overlapping incidents affecting the configured host. 'url' points at the JSON feed. 'cache_minutes' limits how often the feed is re-fetched. 'lookback_minutes' controls how far back from the alert time an incident is still considered 'possibly related'. 'default_host' is the global fallback host used for matching (e.g. 'dus1-1.pbs-host.de'); per-datastore / per-namespace overrides live in 'host_overrides'.",
  "status_feed": {
    "enabled": true,
    "url": "https://status.remote-backups.com/index.json",
    "cache_minutes": 10,
    "lookback_minutes": 120,
    "default_host": ""
  },

  "_comment_host_overrides": "Per-datastore (and optionally per-namespace) overrides for the host used when matching alerts against the status feed. Each entry: {datastore_id, namespace, host}. An empty namespace applies to the whole datastore. Resolution picks the most specific match: (datastore_id, namespace) > (datastore_id, '') > status_feed.default_host.",
  "host_overrides": [],

  "_comment_sources": "Optional list of datastore sources (cloud + local PBS). Leave empty [] to use the top-level api_base as a single implicit remote_backups source.",
  "sources": [],

  "_comment_sync_links": "Optional declarative push-sync links between a source datastore (typically a local PBS) and a target datastore (typically remote-backups.com). See docs/sync_links.md.",
  "sync_links": []
}
```

Per-group manual and locked schedules are stored separately in `alerting/group_rules.json`.
Supported manual schedule types are `daily`, `weekly`, and `interval`.

> [!TIP]
> **Easy configuration**: All parameters below can be configured through the Web UI interface (⚙️ Alerting Configuration) when both tools are running, instead of manually editing JSON files.

| Parameter | Description |
|-----------|-------------|
| `ntfy_topic` | **Configure to enable push notifications** (e.g., "your-alerts"). Leave empty to disable external notifications. Both `ntfy_topic` and `ntfy_url` must be set for notifications to be active |
| `ntfy_token` | Optional. Bearer token for private ntfy instances |
| `ntfy_url` | ntfy server URL (default: `https://ntfy.sh`). Must be set together with `ntfy_topic` for push notifications to work |
| `heartbeat_url` | Optional HTTP(S) GET ping URL called when **no alerts are detected** (success ping). If only this field is set and alerts exist, no ping is sent — the resulting timeout signals the problem to the monitoring tool. Also skipped when ntfy delivery fails (timeout still signals the problem). If the ping itself fails, an urgent alert is sent via ntfy. **Uptime Kuma (Push monitor):** use the URL shown in the monitor with `?status=up&msg=OK&ping=` |
| `heartbeat_fail_url` | Optional HTTP(S) GET ping URL called when **alerts are detected** (fail ping). Also pinged when ntfy delivery fails — so an external monitor receives an active failure signal even when push delivery is broken. Can be combined with `heartbeat_url` for explicit success/fail signalling. **Uptime Kuma:** same URL and token as `heartbeat_url`, but with `?status=down&msg=PROBLEM&ping=` |
| `ignored_groups` | List of backup groups (datastore, namespace, type, id) to exclude from alert generation. Each entry can optionally include `expires_at` (ISO 8601) for temporary ignores |
| `storage_warn_percent` | Storage warning threshold in percent |
| `storage_crit_percent` | Storage critical threshold in percent |
| `gc_max_age_hours` | GC considered overdue after X hours |
| `verification_max_age_days` | Verification considered overdue after X days |
| `replication_stale_multiplier` | Multiplier applied to the replication interval when deriving the "Replication Stale" threshold. Must be > 1.0 (otherwise an alert would fire on every interval). Default: `2.0`. Configurable via the Web UI under **Thresholds** |
| `replication_stale_grace_minutes` | Non-negative buffer added to the replication interval before the stale threshold applies. Final threshold: `max(interval + grace, interval × multiplier)`. Default: `30` |
| `notification_priorities.warning` | ntfy priority for warning-tier alerts (default: `4` = high). Applies to: GC failed/overdue/never ran, host offline, missed backup, storage warning, replication stale, immutable disable pending, snapshots unexpectedly removed. If `schedule_learning.downgrade_when_offschedule` is enabled and an off-schedule snapshot exists the same day, missed-backup alerts are downgraded to priority `3` instead |
| `notification_priorities.critical` | ntfy priority for critical-tier alerts (default: `5` = urgent). Applies to: storage critical, verification failed, all backups gone, API unreachable, heartbeat failed |
| `notification_priorities.per_alert` | Optional object to override priority for individual alert types. Keys match the alert type (e.g. `"gc_failed"`, `"verification_overdue"`, `"all_backups_gone"`). Set a value (`1`-`5`) to override, `"ignore"` to suppress that alert type, or omit/`null` to fall back to the tier default. Configurable via **Per-Alert Priority Overrides** in the Web UI |
| `quiet_hours.enabled` | Enable quiet hours (true/false) |
| `quiet_hours.min_priority` | Only send alerts at or above this priority during quiet hours |
| `schedule_learning.enabled` | Enable learned backup-window detection |
| `schedule_learning.timezone` | Timezone used for schedule learning. Use `local` or an IANA timezone such as `Europe/Berlin` |
| `schedule_learning.history_window_days` | How many days of observed snapshot history are considered for learning |
| `schedule_learning.min_occurrences` | Required matching observations per weekday/time slot before it becomes active |
| `schedule_learning.time_tolerance_minutes` | Allowed schedule deviation in minutes for learning and slot matching. Default: `30` |
| `schedule_learning.due_grace_minutes` | How long a learned backup window may be late before a missed-backup alert is emitted. Default: `30` |
| `schedule_learning.stale_after_days` | Extra days beyond the normal weekly slot cadence before a learned slot is treated as stale |
| `schedule_learning.snapshot_retention_count` | How many recent snapshots per backup group are stored in state **and shown in the Backup Browser** (default: 50). Used for schedule learning and snapshot-loss detection — raise this for groups that keep more daily backups than the current value |
| `schedule_learning.observed_snapshot_history_max` | Longer-term observed snapshot history retained per backup group for schedule inference (default: 1000). Higher values give schedule learning more data at the cost of state size |
| `schedule_learning.downgrade_when_offschedule` | When `true` (default), missed-backup alerts are downgraded from priority `4` to `3` and further alerts for that same missed occurrence are suppressed until the next expected backup if an off-schedule snapshot is already present on that day |
| `alert_cooldown_minutes` | Minimum minutes between repeated alerts of the same type |
| `daemon_interval_seconds` | How often the daemon checks for issues when running in daemon mode (`--daemon`, `--daemon 0`, or Docker container, seconds, default: 1800). A positive CLI value such as `--daemon 600` overrides this setting. Configurable via the Web UI Settings panel under **Daemon Interval (minutes)** — the UI converts automatically. |
| `storage_history.raw_retention_days` | How long raw storage samples are kept before being promoted to the hourly tier (default: `7`). Collected on every alerting daemon run |
| `storage_history.hourly_retention_days` | How long hourly medians are kept before being promoted to the 6-hourly tier (default: `30`) |
| `storage_history.sixhour_retention_days` | How long 6-hourly medians are kept before being promoted to the daily tier (default: `90`) |
| `storage_history.daily_retention_days` | Retention for the daily tier. `null` (default) keeps daily medians forever; otherwise a positive integer in days |
| `storage_history.min_sample_interval_seconds` | Minimum spacing between raw samples; dedup for rapid daemon reruns (default: `300`, minimum `60`) |
| `storage_history.rescale_history_max_entries` | Max number of plan-rescale events retained per datastore (shown as markers on the usage-history chart, default: `1000`). All `storage_history.*` keys are configurable via the Web UI **Usage History** settings tab |
| `pbs_backfill.enabled` | Enable one-shot import of native PBS RRD usage history on first successful poll or via **Reimport history** in the Web UI (default: `true`) |
| `pbs_backfill.timeframes` | PBS RRD timeframes to fetch (`["day", "month", "year", "decade"]` by default; valid: `hour`, `day`, `week`, `month`, `year`, `decade`) |
| `pbs_backfill.cf` | PBS RRD consolidation function (`AVERAGE` or `MAX`, default: `AVERAGE`) |
| `status_feed.enabled` | Enable enrichment of alerts with context from the remote-backups.com status feed (default: `true`). When disabled, no fetches are made and alerts are sent as-is |
| `status_feed.url` | URL of the JSON status feed (default: `https://status.remote-backups.com/index.json`). Must be an `http://` or `https://` URL, max 2048 chars |
| `status_feed.cache_minutes` | How long a successful feed fetch is cached in-process before being refreshed. Range `1`–`1440`, default: `10` |
| `status_feed.lookback_minutes` | How far back (from the alert time) a resolved incident may still be considered "possibly related" and attached to an alert. Range `5`–`10080`, default: `120` |
| `status_feed.default_host` | Global fallback host used for status-feed matching (e.g. `dus1-1.pbs-host.de`). Empty means no match unless `host_overrides` resolves one. Max 253 chars |
| `host_overrides` | List of `{datastore_id, namespace, host}` entries overriding the host used for status-feed matching. Empty `namespace` applies to the whole datastore; the most specific match wins. Entries must be unique per `(datastore_id, namespace)` pair. Configurable via the Web UI **Status Feed** settings tab |
| `sources` | Optional list of datastore sources (`type: "remote_backups"` or `"pbs"`). Leave empty `[]` to use the top-level `api_base` as an implicit cloud source. Configurable via **Settings → Sources** — see [docs/pbs_source.md](docs/pbs_source.md) |
| `sync_links` | Optional declarative push-sync links between a source datastore (typically a local PBS) and a target datastore (typically a `remote-backups.com` cloud datastore). Each entry pins a push schedule, grace window, group filter, and optional PBS `/config/sync` job reference. Configurable via **Settings → Push Links** — see [docs/sync_links.md](docs/sync_links.md) for the full field reference and alert catalogue |

The following can also be set as environment variables (in `.env` or the shell):

| Environment Variable | Description |
|---------------------|-------------|
| `API_KEY` | Monitoring API token for `remote-backups.com` cloud sources (required when monitoring cloud datastores; local PBS sources use their configured `token_env`, e.g., `PBS_HOME_TOKEN`). |
| `ALERTING_DATA_DIR` | Override the directory where `config.json`, `state.json`, and `group_rules.json` are stored. Defaults to the `alerting/` script directory. Can be set in `.env` or the shell. Set automatically in Docker containers (`/app/data`). |
| `NTFY_TOKEN` | Override the `ntfy_token` stored in `config.json`. Prefer this over storing the token on disk (e.g. `NTFY_TOKEN=tk_yoursecrettoken`). |

</details>

<details>
<summary><strong>Alert Priorities (ntfy)</strong></summary>

Each alert type has a **base priority** that determines which severity tier it falls into. The tier priority is then applied according to `notification_priorities.warning` / `.critical` (defaults: 4 = high, 5 = urgent). Individual alert types can be overridden independently via `notification_priorities.per_alert` or through **Per-Alert Priority Overrides** in the Web UI settings.

| Base | Tier | Alert types |
|------|------|-------------|
| 5 → critical | default: 5 (urgent) | Storage ≥ crit%, verification failed, all backups gone, API unreachable, heartbeat failed |
| 4 → warning | default: 4 (high) | GC failed, host offline, missed backup window/interval, replication stale/never synced, immutable disable pending, snapshots unexpectedly removed, push sync missed, push group missing, push sync failed |
| 3 (no tier mapping) | stays at 3 (default) | Storage ≥ warn%, GC overdue/never ran, verification overdue/never ran |

When `schedule_learning.downgrade_when_offschedule` is enabled, missed backup window/interval alerts are emitted at priority `3` and temporarily suppressed until the next expected backup time if an off-schedule snapshot was already detected on the same day.

> **Per-alert overrides** (e.g. `"gc_never_ran": 2`) take precedence over both the base priority and the tier defaults. Set a key to `"ignore"` to suppress that alert type entirely, or set it to `null` / omit it to fall back to the tier behaviour.

**Valid per-alert keys:** `gc_failed`, `gc_never_ran`, `gc_overdue`, `verification_failed`, `verification_never_ran`, `verification_overdue`, `storage_warning`, `storage_critical`, `all_backups_gone`, `snapshots_unexpectedly_removed`, `missed_backup_window`, `missed_backup_interval`, `host_offline`, `api_unreachable`, `api_unhealthy`, `monitoring_api_error`, `heartbeat_failed`, `ntfy_delivery_failed`, `immutable_disable_pending`, `replication_never_synced`, `replication_stale`, `push_sync_missed`, `push_group_missing`, `push_sync_failed`

</details>

---

## Advanced / Reference

<details>
<summary><strong>API Limitations</strong></summary>

The Monitoring API is read-only. It now exposes live PBS namespaces, backup groups, and snapshots, but the following is still **not** available through this API:

- Whether a snapshot came from an automatic or manual run
- Configured backup schedules or frequencies per group
- I/O graphs or long-term time-series data

Per-snapshot verification status is displayed in the Web UI when the backup
inventory payload contains it, but the alerting script still evaluates
datastore-level verification status and learned backup windows rather than
treating per-snapshot verification as a scheduling signal.

The alerting script now persists backup-browser inventory per namespace and group and learns conservative weekday/time slots or short intervals from that history. Current backup alerting can detect:
- ✅ Whether all visible PBS backups have disappeared
- ✅ Whether a snapshot count drops below what the `keep_last` prune policy permits (unexpected deletion)
- ✅ Whether a learned recurring backup window was missed for a specific backup group
- ✅ Frequent recurring backups such as every 2 hours via interval detection — with optional fixed anchor time for aligned slot detection (e.g. `06:00` + every 2 h → 06:00, 08:00, 10:00 …)
- ✅ Daily recurring backups as a dedicated editable schedule type
- ✅ Off-schedule same-day snapshots as context without treating them as proof that the learned window ran
- ❌ More complex cadences such as monthly, biweekly, or truly irregular schedules

</details>

<details>
<summary><strong>Endpoints Used</strong></summary>

| Endpoint | Auth | Description |
|----------|------|-------------|
| `GET /monitoring/v1/datastores` | Bearer | All datastores with live metrics |
| `GET /monitoring/v1/datastores/{id}` | Bearer | Details incl. prune, autoscaling, replication |
| `GET /monitoring/v1/datastores/{id}/backups` | Bearer | Namespace-aware PBS backup inventory |
| `GET /monitoring/v1/datastores/{id}/backups/rsync` | Bearer | rsync backup data (Web UI) |
| `GET /monitoring/v1/datastores/{id}/backups/sftp` | Bearer | SFTP backup data (Web UI) |
| `GET /monitoring/v1/datastores/{id}/backups/zfs-recv` | Bearer | ZFS-recv backup data (Web UI) |
| `GET /monitoring/v1/datastores/{id}/rescale-log` | Bearer | Resize history |
| `GET /health` | — | Platform health |
| `GET /public/total-storage` | — | Total platform storage |
| `GET /public/backups-30-days` | — | Platform backup count (30 days) |
| `GET /public/traffic-30-days` | — | Platform traffic (30 days) |

</details>

<details>
<summary><strong>Project Structure</strong></summary>

```
PBS_monitor/
├── .dockerignore                   # Docker build exclusions
├── .env.example                    # Environment variable template
├── .gitignore
├── docker-compose.yml              # Docker Compose deployment
├── pyproject.toml                  # Ruff & pytest configuration
├── VERSION                         # Current release version
├── LICENSE
├── README.md                       # English documentation
├── README_DE.md                    # German documentation
├── .github/
│   └── workflows/
│       ├── ci.yml                  # CI: lint, tests, Docker build, Trivy, smoke-test
│       └── docker-publish.yml      # CI/CD: build and publish Docker images
├── docker/                         # Docker deployment & QA compose files
│   ├── docker-compose.qa.yml       # QA Compose (demo / live / pbs-e2e profiles)
│   ├── entrypoint.sh               # Non-root container entrypoint
│   ├── quick-deploy.sh             # One-command deployment script
│   ├── alerting/
│   │   └── Dockerfile
│   └── webui/
│       └── Dockerfile
├── docs/                           # Technical module & workflow documentation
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
├── screenshots/                    # UI screenshots & animated demo GIFs
│   └── demos/                      # Workflow GIFs embedded in this README
├── tests/                          # Automated unit, UI-E2E & live suites
│   ├── conftest.py
│   ├── test_*.py                   # Unit & integration test suites
│   ├── ui/                         # Playwright UI/E2E suite (`pytest -m ui`)
│   ├── live/                       # Read-only live smoke suite (`pytest -m live`)
│   ├── qa/                         # Demo mock server, seeder & media capture
│   ├── e2e/pbs/                    # Ephemeral PBS container fixture
│   ├── requirements.txt
│   └── requirements-ui.txt         # Optional Playwright dependency for UI/media QA
├── webui/                          # Tool 1: Web Dashboard
│   ├── app.py                      # Flask server (routes, session handling)
│   ├── alerting_ui.py              # Alerting-related UI routes and helpers
│   ├── normalizers.py              # Input normalisation helpers
│   ├── validators.py               # Input validation and SSRF protection
│   ├── requirements.txt
│   ├── static/
│   │   ├── css/source-badges.css   # Cloud / local source badge styles
│   │   ├── favicon.png
│   │   └── js/dashboard.js         # Dashboard JavaScript
│   └── templates/
│       ├── index.html              # Single-page dashboard
│       └── login.html              # Login page (used when WEBUI_PASSWORD is set)
└── alerting/                       # Tool 2: Monitoring + Alerting
    ├── monitor.py                  # Main monitoring script (entry point)
    ├── normalization.py            # Data normalisation helpers
    ├── notification.py             # ntfy notification dispatch
    ├── schedule.py                 # Schedule learning and missed-backup detection
    ├── status_feed.py              # remote-backups.com status feed enrichment
    ├── sync_links.py               # Push-sync-link evaluation engine (PBS → cloud)
    ├── sources/                    # Source adapters (remote_backups & local PBS)
    │   ├── base.py
    │   ├── pbs.py                  # Local PBS REST API adapter
    │   ├── pbs_calendar.py         # PBS schedule expression parser
    │   ├── pbs_rrd.py              # PBS RRD usage history backfill
    │   ├── registry.py             # Source config & adapter builder
    │   └── remote_backups.py       # remote-backups.com Monitoring API adapter
    ├── requirements.txt
    ├── config.json.example         # Alerting configuration template
    ├── config.json                 # Local config (gitignored)
    ├── group_rules.json            # Local per-group rules (gitignored, auto-generated)
    ├── state.json                  # Runtime state (gitignored, auto-generated)
    └── notification_log.json       # Notification history (gitignored, auto-generated)
```

</details>

---

## Contact

If you have questions, suggestions, or encounter issues with this project, feel free to reach out:

📧 **Email:** [maschkef-git@pm.me](mailto:maschkef-git@pm.me)

---

## License

This project is licensed under the MIT License — see the [LICENSE](LICENSE) file for details.
