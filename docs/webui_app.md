# Technical Documentation: webui/app.py

## Overview
This file is the main entry point for the Flask-based Web User Interface of the PBS Monitor. It exposes a set of REST APIs consumed by the frontend JavaScript (like `dashboard.js`), handles authentication, proxies requests to the upstream `remote-backups.com` API, and integrates directly with the alerting backend configuration and state to provide the UI.

## Application Setup & Security

### Security Configuration
- **Rate Limiting:** `flask_limiter` is configured globally. The default limit is 200 requests per minute, with specific stricter limits on login (10/min) and testing endpoints (10/min) to prevent brute force while remaining usable for a single admin.
- **Reverse Proxy Support:** Handles `X-Forwarded-For` and `X-Real-IP` if `WEBUI_PROXY_COUNT > 0` using Werkzeug's `ProxyFix`.
- **Cookies & Sessions:** Uses a random 32-byte hex `secret_key` for session signing. Cookies are flagged `HttpOnly`, `SameSite=Lax`, and `Secure` (if `WEBUI_SECURE_COOKIES` is 1).
- **Security Headers:** The `@app.after_request` decorator injects strict headers like `X-Frame-Options: DENY`, and `Permissions-Policy`. The `Content-Security-Policy` header is restrictive by default but can be overridden via the `WEBUI_CSP` environment variable to support embedding or reverse-proxy injections.
- **Audit Logging:** Emits simple text-based log lines to the Flask standard logger for security-relevant actions (logins, config changes, testing) to maintain an audit trail without enterprise SIEM overhead.

### Authentication Middlewares
- **`@require_auth`**: Decorates routes to demand a valid session. Redirects to `/login` for HTML routes, or returns `401 Unauthorized` for `/api/` JSON routes. Can be bypassed entirely if no `WEBUI_PASSWORD` is set.
- **`@require_csrf`**: Decorates state-changing `POST`/`DELETE` routes. Validates the `X-CSRF-Token` header against the token stored in the user's session. Returns `403` on failure.

## Route Definitions

### HTML Views
- **`/login` (GET/POST)**: Handles password submission. Compares `WEBUI_PASSWORD` and sets the `authenticated` session flag on success. Also validates a hidden form nonce against login-CSRF.
- **`/logout` (POST)**: Clears the session dictionary.
- **`/` (GET)**: Serves the `index.html` dashboard SPA.

### Read-Only API Endpoints
These endpoints fetch data to populate the frontend tables.

- **`/api/datastores`**: The heavy "full load" endpoint. Proxies to `/monitoring/v1/datastores`, fetching details (rescale logs, metric history, GC, replication). Calls `alerting_ui.build_visual_alerting` to map the backend rules into visual `issues` and `health` labels, and attaches `autoscaling.projection` (scale-up/scale-down GB triggers and post-step simulation via `alerting.storage_analytics.compute_autoscaling_info`) for cloud datastores.
- **`/api/datastores/metrics`**: A lightweight, fast-refresh variant of `/api/datastores`. Skips deep backup inventory fetches and rescale logs, evaluating alerts strictly against the cached `state.json`, while keeping `size_gb` and `autoscaling.projection` current.
- **`/api/datastores/<id>/storage-history`**: Serves locally persisted multi-tier storage history samples (`raw`/`hourly`/`sixhour`/`daily`) from `state.json` for a preset `range` or custom `from`/`to` zoom window.
- **`/api/datastores/<id>/storage-history/forecast`**: Computes an optional linear storage-usage forecast from `state.json` over a selectable basis window (`fit_from`/`fit_to`) and `horizon_days` via `alerting.storage_analytics.compute_storage_forecast`. Supports future stepped `±100 GB` autoscaling simulation when live autoscaling query parameters are provided.
- **`/api/datastores/<id>/backups`**: Proxies requests for the Backup Browser view. Groups PBS namespaces and snapshots using `normalizers.normalize_namespace`, including per-snapshot verification state when present. Also fetches rsync, sftp, and zfs-recv protocol data and hides trivial zfs-recv metadata-only payloads.
- **`/api/health`** & **`/api/platform-stats`**: Proxies to public unauthenticated `remote-backups.com` APIs.
- **`/api/alerting/config` (GET)**: Returns the current config.json with secrets stripped (using `validators._redact_config`).
- **`/api/alerting/notification-log` (GET)**: Reads and returns the notification history log.
- **`/api/webui/info`**: Returns diagnostic data (Docker status, read-only mode, current `VERSION` used by the frontend update checker).

### State-Changing API Endpoints (POST / DELETE)
These routes modify configuration and state. They enforce CSRF tokens and the `read_only_guard()` (which aborts with `403` if `WEBUI_READ_ONLY` is enabled).

- **`/api/alerting/config` (POST)**: 
  Saves user modifications to the backend configuration.
  **Logic:** Validates the incoming payload against `validators._validate_config_payload`. Uses `_write_json_atomic` to safely rewrite `config.json`. Per-alert priority overrides accept numeric values (`1`-`5`), `null` (fallback), or `"ignore"` (suppress that alert type).
- **`/api/alerting/group-rule` (POST)**:
  Configures or overrides a specific scheduled backup rule (interval, daily, weekly, or none) for a datastore group. Persists to `group_rules.json`.
- **`/api/alerting/ignore-group` (POST) / `/api/alerting/unignore-group` (POST)**:
  Adds or removes a specific backup group from the `ignored_groups` array in `config.json`, silencing alerts for it.
- **`/api/alerting/notification-log` (DELETE)**:
  Clears the rolling `notification_log.json` history.
- **`/api/alerting/notification-log/entry` (DELETE)**:
  Deletes a single notification-log entry by timestamp and rewrites `notification_log.json` atomically.

### Testing Endpoints
- **`/api/alerting/test/dry-run`**: Triggers a simulated run of `monitor.py` logic. Calculates active alerts but stops before invoking `send_ntfy`.
- **`/api/alerting/test/live`**: Actually calls `alert_monitor.run_check(config, state)` and captures its `stdout` output string.
- **`/api/alerting/test/notify`**: Uses `requests.post` to dispatch a standalone "Test Notification" string to the configured ntfy topic.

## Production Execution
If `FLASK_DEBUG` is false, it imports and binds the WSGI application to the `waitress` production server on `WEBUI_HOST:WEBUI_PORT` instead of using the Flask dev server.
