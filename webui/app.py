"""PBS Monitor Web UI — Ad-hoc status dashboard for remote-backups.com datastores."""

import contextlib
import io
import json
import math
import os
import secrets
import sys
import time
from datetime import UTC, datetime, timedelta
from functools import wraps
from pathlib import Path
from urllib.parse import quote

import requests
from dotenv import load_dotenv
from flask import Flask, jsonify, redirect, render_template, request, session, url_for
from flask_limiter import Limiter
from flask_limiter.util import get_remote_address
from werkzeug.middleware.proxy_fix import ProxyFix

PROJECT_ROOT = Path(__file__).resolve().parent.parent
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from alerting import monitor as alert_monitor
from alerting import status_feed as _status_feed
from alerting import storage_analytics as _storage_analytics
from alerting.sources import (
    PbsAdapter,
    RemoteBackupsAdapter,
    SourceConnectionError,
    build_source,
)
from webui import alerting_ui as _alerting_ui
from webui import normalizers as _normalizers
from webui import validators as _validators
from webui.normalizers import normalize_backup_snapshot

load_dotenv(PROJECT_ROOT / ".env")

app = Flask(__name__, static_folder="static")

limiter = Limiter(
    get_remote_address,
    app=app,
    default_limits=["200 per minute"],
    storage_uri="memory://",
)


@app.errorhandler(429)
def ratelimit_handler(e):
    return jsonify({"error": "Rate limit exceeded. Please slow down."}), 429

# Support a configurable data directory so Docker containers can mount a
# persistent volume separate from the application code.
_alerting_data_env = os.environ.get("ALERTING_DATA_DIR", "").strip()
_alerting_data_dir = Path(_alerting_data_env) if _alerting_data_env else (PROJECT_ROOT / "alerting")
ALERTING_CONFIG_PATH = _alerting_data_dir / "config.json"
ALERTING_STATE_PATH = _alerting_data_dir / "state.json"
ALERTING_LOG_PATH = _alerting_data_dir / "notification_log.json"

WEBUI_HOST = os.environ.get("WEBUI_HOST", "127.0.0.1")
try:
    WEBUI_PORT = int(os.environ.get("WEBUI_PORT", "5111"))
except ValueError:
    WEBUI_PORT = 5111
WEBUI_READ_ONLY = os.environ.get("WEBUI_READ_ONLY", "").lower() in ("1", "true", "yes")
FLASK_DEBUG = os.environ.get("FLASK_DEBUG", "").lower() in ("1", "true", "yes")
WEBUI_PASSWORD = os.environ.get("WEBUI_PASSWORD", "").strip()
WEBUI_SECRET_KEY = os.environ.get("WEBUI_SECRET_KEY", "").strip()
# When set, overrides ntfy_token from config.json without ever writing the
# secret to disk.  Follows the same pattern as WEBUI_SECRET_KEY.
NTFY_TOKEN = os.environ.get("NTFY_TOKEN", "").strip()
# Set to 1 when the app is served via HTTPS (Traefik/reverse-proxy with TLS).
# Enforces the Secure flag on the session cookie so it is never sent over HTTP.
WEBUI_SECURE_COOKIES = os.environ.get("WEBUI_SECURE_COOKIES", "").lower() in ("1", "true", "yes")
# Set to 1 to omit absolute server paths from /api/webui/info responses.
WEBUI_HIDE_SERVER_PATHS = os.environ.get("WEBUI_HIDE_SERVER_PATHS", "").lower() in ("1", "true", "yes")
# Number of reverse-proxy hops in front of Flask (e.g. 1 for a single Traefik
# instance).  When non-zero, Flask reads the real client IP from the
# X-Forwarded-For header rather than using the Docker-internal proxy address.
# Only set this when you control the proxy and trust its headers.
try:
    WEBUI_PROXY_COUNT = int(os.environ.get("WEBUI_PROXY_COUNT", "0"))
except ValueError:
    WEBUI_PROXY_COUNT = 0

# When running behind a reverse proxy (e.g. Traefik), wrap the app so that
# request.remote_addr reflects the real client IP.
# ProxyFix handles X-Forwarded-For / X-Forwarded-Proto / X-Forwarded-Host.
# The outer wrapper additionally honours X-Real-IP (the header Traefik sets
# by default), so REMOTE_ADDR is correct even when X-Forwarded-For is absent.
if WEBUI_PROXY_COUNT > 0:
    _proxified = ProxyFix(app.wsgi_app, x_for=WEBUI_PROXY_COUNT, x_proto=WEBUI_PROXY_COUNT, x_host=WEBUI_PROXY_COUNT)

    def _real_ip_middleware(environ, start_response):
        real_ip = environ.get("HTTP_X_REAL_IP", "").strip()
        if real_ip:
            environ["REMOTE_ADDR"] = real_ip
        return _proxified(environ, start_response)

    app.wsgi_app = _real_ip_middleware


# ── Re-exports for backward compatibility (tests import these from webapp) ─────
# Sentinel and pure helpers live in validators.py; expose them here so that
# existing tests referencing ``webapp._TOKEN_SENTINEL`` etc. keep working.
_TOKEN_SENTINEL = _validators._TOKEN_SENTINEL
_validate_ntfy_url = _validators._validate_ntfy_url
_validate_group_rule_payload = _validators._validate_group_rule_payload


def _redact_config(cfg: dict) -> dict:
    """Return a copy of cfg safe for browser consumption (secrets replaced with sentinel)."""
    return _validators._redact_config(cfg, ntfy_token_override=NTFY_TOKEN)


def _source_env_status(cfg: dict) -> dict:
    """Return non-secret credential presence info for each configured source."""
    status = {}
    for entry in cfg.get("sources") or []:
        env_name = None
        if entry.get("type") == "remote_backups":
            env_name = entry.get("api_key_env", "API_KEY")
        elif entry.get("type") == "pbs":
            env_name = entry.get("token_env")
        if env_name:
            status[entry.get("id", "")] = {
                "env_name": env_name,
                "is_set": bool(os.environ.get(env_name, "")),
            }
    return status


def _validate_config_payload(payload: dict) -> None:
    """Validate a user-supplied alerting config payload; raises ValueError on bad input."""
    _validators._validate_config_payload(payload, alert_monitor.coerce_int)


# ── Secret key configuration ──────────────────────────────────────────────────

def _configure_secret_key() -> str:
    """Return the Flask secret key from environment, or a volatile fallback."""
    if WEBUI_SECRET_KEY:
        return WEBUI_SECRET_KEY
    if WEBUI_PASSWORD:
        print(
            "[WARN] WEBUI_PASSWORD is set but WEBUI_SECRET_KEY is not. "
            "Sessions will be invalidated on every restart. "
            "Set WEBUI_SECRET_KEY to a random hex string for stable sessions.",
            file=sys.stderr,
        )
    return secrets.token_hex(32)


app.secret_key = _configure_secret_key()
app.config["SESSION_COOKIE_HTTPONLY"] = True
app.config["SESSION_COOKIE_SAMESITE"] = "Lax"
app.config["SESSION_COOKIE_SECURE"] = WEBUI_SECURE_COOKIES


@app.after_request
def add_security_headers(response):
    """Inject security headers on every response."""
    response.headers["X-Content-Type-Options"] = "nosniff"
    response.headers["X-Frame-Options"] = "DENY"
    response.headers["Referrer-Policy"] = "strict-origin-when-cross-origin"
    response.headers["Permissions-Policy"] = "geolocation=(), microphone=(), camera=()"
    response.headers["Cross-Origin-Opener-Policy"] = "same-origin"
    response.headers["Content-Security-Policy"] = os.environ.get("WEBUI_CSP", (
        "default-src 'self'; "
        "script-src 'self' 'unsafe-inline'; "
        "style-src 'self' 'unsafe-inline'; "
        "img-src 'self' data:; "
        "connect-src 'self' https://api.github.com; "
        "font-src 'self'; "
        "object-src 'none'; "
        "base-uri 'self'; "
        "form-action 'self'; "
        "frame-ancestors 'none';"
    ))
    return response


# ── Audit logging ─────────────────────────────────────────────────────────────

def _audit(action: str, **kwargs) -> None:
    """Emit a simple log line for a security-relevant event."""
    details = ", ".join(f"{k}={v}" for k, v in kwargs.items())
    msg = f"Audit: {action} (IP: {request.remote_addr})"
    if details:
        msg += f" - {details}"
    app.logger.info(msg)


# ── Auth helpers ──────────────────────────────────────────────────────────────

def auth_enabled() -> bool:
    """Return True when password-based authentication is configured."""
    return bool(WEBUI_PASSWORD)


def _get_or_create_csrf_token() -> str:
    """Return the per-session CSRF token, creating it if necessary."""
    if "csrf_token" not in session:
        session["csrf_token"] = secrets.token_hex(32)
    return session["csrf_token"]


def require_auth(f):
    """Decorator: redirect to /login (or return 401 for API routes) when auth is enabled."""
    @wraps(f)
    def decorated(*args, **kwargs):
        if not auth_enabled():
            return f(*args, **kwargs)
        if not session.get("authenticated"):
            if request.path.startswith("/api/"):
                return jsonify({"error": "Authentication required"}), 401
            return redirect(url_for("login"))
        return f(*args, **kwargs)
    return decorated


def require_csrf(f):
    """Decorator: validate X-CSRF-Token header for all state-changing routes."""
    @wraps(f)
    def decorated(*args, **kwargs):
        if not auth_enabled():
            return f(*args, **kwargs)
        token = request.headers.get("X-CSRF-Token", "")
        expected = session.get("csrf_token", "")
        if not token or not secrets.compare_digest(token, expected):
            return jsonify({"error": "CSRF validation failed"}), 403
        return f(*args, **kwargs)
    return decorated


# ── Thin wrappers around alerting_ui helpers (inject module-level paths) ──────

def load_visual_alerting_config() -> dict:
    return _alerting_ui.load_visual_alerting_config(ALERTING_CONFIG_PATH)


def load_visual_alerting_state() -> tuple:
    return _alerting_ui.load_visual_alerting_state(ALERTING_STATE_PATH)


def load_visual_group_rules() -> tuple:
    return _alerting_ui.load_visual_group_rules()


def build_visual_alerting(
    detail, alerting_config, alerting_state, group_rules, rules_source,
    *, adapter=None, fetch_inventory=True,
    evaluate_schedules=True, managed_target_groups=None,
):
    return _alerting_ui.build_visual_alerting(
        detail, alerting_config, alerting_state, group_rules, rules_source,
        ALERTING_STATE_PATH, adapter=adapter, fetch_inventory=fetch_inventory,
        evaluate_schedules=evaluate_schedules,
        managed_target_groups=managed_target_groups,
    )


def evaluate_visual_sync_links(datastores, alerting_config, alerting_state, fetched_datastore_ids):
    return _alerting_ui.evaluate_visual_sync_links(
        datastores, alerting_config, alerting_state, fetched_datastore_ids,
    )


def finalize_deferred_schedule_eval(detail, alerting_payload, alerting_config, alerting_state, managed_target_groups):
    return _alerting_ui.finalize_deferred_schedule_eval(
        detail, alerting_payload, alerting_config, alerting_state, managed_target_groups,
    )


def _collect_managed_target_groups(alerting_config, alerting_state):
    from alerting.sync_links import collect_managed_target_groups
    return collect_managed_target_groups(
        alerting_config.get("sync_links") or [], alerting_state, alerting_config,
    )


def _finalize_pass2(
    datastores: list,
    detail_by_id: dict,
    alerting_config: dict,
    alerting_state: dict,
    fetched_datastore_ids,
) -> None:
    """Phase 4 Pass 2: deferred schedule eval + push-sync-link evaluation.

    Mutates *datastores* in place so each entry's ``alerting`` sub-dict reflects
    the full alert set (storage/gc/verify + missed-backup + push-sync) and each
    entry gains a ``sync_info`` block.  Also refreshes the top-level ``health``
    and ``issues`` fields so the dashboard can trust them without reading the
    alerting sub-dict.
    """
    managed = _collect_managed_target_groups(alerting_config, alerting_state)
    for entry in datastores:
        detail = detail_by_id.get(entry.get("id"))
        if detail is None:
            continue
        finalize_deferred_schedule_eval(
            detail, entry.get("alerting") or {}, alerting_config,
            alerting_state, managed,
        )
    evaluate_visual_sync_links(
        datastores, alerting_config, alerting_state, fetched_datastore_ids,
    )
    # Reconcile the top-level health/issues with the final alerting payload.
    for entry in datastores:
        alerting_payload = entry.get("alerting") or {}
        alert_count = alerting_payload.get("alert_count") or 0
        issues = entry.setdefault("issues", [])
        # Drop any stale "N active alerts" line added during Pass 1 for routes
        # that computed it before Pass 2 merged in the new alerts.
        issues[:] = [i for i in issues if not i.endswith(" active alerts")
                     and not i.endswith(" push-sync alert(s)")]
        if alert_count:
            issues.append(f"{alert_count} active alerts")
        payload_health = alerting_payload.get("health")
        current_health = entry.get("health") or "healthy"
        if payload_health == "critical":
            entry["health"] = "critical"
        elif payload_health == "warning" and current_health != "critical":
            entry["health"] = "warning"


# ── Convenience aliases for normalizer functions used directly in routes ───────
format_bytes = _normalizers.format_bytes
time_ago = _normalizers.time_ago
time_until = _normalizers.time_until
normalize_namespace = _normalizers.normalize_namespace
should_hide_zfs_recv = _normalizers.should_hide_zfs_recv


RESCALE_RANGE_ALLOWED = ("7d", "14d", "30d", "90d", "365d", "all")

STORAGE_HISTORY_RANGE_ALLOWED = ("7d", "30d", "90d", "365d", "all")

# Which tiers to serve per range request.  Longer ranges concatenate multiple
# tiers (raw stays full-resolution for recent data; older spans are coarser).
STORAGE_HISTORY_RANGE_TIERS = {
    "7d": ("raw",),
    "30d": ("raw", "hourly"),
    "90d": ("raw", "hourly", "sixhour"),
    "365d": ("raw", "hourly", "sixhour", "daily"),
    "all": ("raw", "hourly", "sixhour", "daily"),
}

STORAGE_HISTORY_ALL_TIERS = ("raw", "hourly", "sixhour", "daily")


def _rescale_range_cutoff(range_str):
    """Return a UTC datetime cutoff for a rescale range string, or None for 'all'."""
    if range_str == "all":
        return None
    days = int(range_str.rstrip("d"))
    return datetime.now(UTC) - timedelta(days=days)


def _storage_history_range_seconds(range_str):
    """Return the cutoff window in seconds for a storage-history range, or None for 'all'."""
    if range_str == "all":
        return None
    return int(range_str.rstrip("d")) * 86400


def _filter_rescale_history(entries, cutoff):
    """Filter normalized rescale entries by UTC cutoff; entries older than cutoff are dropped."""
    if cutoff is None:
        return list(entries or [])
    filtered = []
    for entry in entries or []:
        ts = entry.get("timestamp")
        if not isinstance(ts, str):
            continue
        try:
            parsed = datetime.fromisoformat(ts)
        except ValueError:
            continue
        if parsed.tzinfo is None:
            parsed = parsed.replace(tzinfo=UTC)
        if parsed >= cutoff:
            filtered.append(entry)
    return filtered


# ── Misc route helpers ────────────────────────────────────────────────────────

def read_only_guard():
    """Return a 403 JSON response when WEBUI_READ_ONLY is active, else None."""
    if WEBUI_READ_ONLY:
        return jsonify({"error": "Dashboard befindet sich im Read-Only-Modus."}), 403
    return None


def _write_json_atomic(path: Path, data) -> None:
    """Atomically write *data* as JSON to *path* via a same-directory temp file."""
    tmp = path.with_name(path.name + ".tmp")
    try:
        with open(tmp, "w", encoding="utf-8") as f:
            json.dump(data, f, indent=2)
        os.replace(tmp, path)
    except Exception:
        with contextlib.suppress(OSError):
            tmp.unlink()
        raise


def _load_alerting_config() -> "tuple[dict, tuple | None]":
    """Load alerting config.json and return (raw_config, error_response).

    Returns ({}, None) when the file does not exist yet (first-run case).
    Returns ({}, (response, status)) when the file exists but is corrupted —
    callers early-return on error_response so the empty dict is never read.
    """
    if not ALERTING_CONFIG_PATH.exists():
        return {}, None
    try:
        with open(ALERTING_CONFIG_PATH) as f:
            return json.load(f), None
    except json.JSONDecodeError:
        return {}, (jsonify({"error": "config.json is corrupted and cannot be parsed. Please fix it manually."}), 500)


def _load_alerting_state_for_write() -> dict:
    """Load and migrate state.json from the webui-managed path.

    Unlike ``alert_monitor.load_state()`` this always reads from
    ``ALERTING_STATE_PATH`` (which test fixtures can patch).  Returns a
    default state document when the file does not exist or cannot be parsed —
    callers are expected to write back via ``_write_json_atomic``.
    """
    if not ALERTING_STATE_PATH.exists():
        return alert_monitor.default_state()
    try:
        with open(ALERTING_STATE_PATH) as f:
            return alert_monitor.migrate_state(json.load(f))
    except (OSError, json.JSONDecodeError):
        return alert_monitor.default_state()


def _build_adapters(alerting_config):
    """Build SourceAdapter instances keyed by source_id for all configured sources.

    Returns ``(adapters, errors)`` where *adapters* is a dict mapping
    source_id → adapter and *errors* is a dict of source_id → error message
    for entries whose construction raised ValueError/RuntimeError.
    """
    adapters: dict = {}
    errors: dict = {}
    for entry in alerting_config.get("sources") or []:
        sid = entry.get("id") or "default"
        try:
            adapter = build_source(entry)
        except (ValueError, RuntimeError) as e:
            errors[sid] = str(e)
            continue
        adapters[adapter.source_id] = adapter
    return adapters, errors


def _adapter_for_datastore(adapters, datastore_id):
    """Resolve the SourceAdapter responsible for *datastore_id*.

    PBS datastore ids are prefixed ``pbs:<source_id>:<store>`` (phase 4);
    everything else is treated as a remote-backups MongoDB ObjectId and
    routed to the first available RemoteBackupsAdapter.
    """
    if isinstance(datastore_id, str) and datastore_id.startswith("pbs:"):
        parts = datastore_id.split(":", 2)
        if len(parts) >= 2:
            return adapters.get(parts[1])
        return None
    for adapter in adapters.values():
        if isinstance(adapter, RemoteBackupsAdapter):
            return adapter
    return None


def _first_remote_backups_adapter(adapters):
    """Return the first RemoteBackupsAdapter in *adapters*, or None."""
    for adapter in adapters.values():
        if isinstance(adapter, RemoteBackupsAdapter):
            return adapter
    return None


def _source_meta(alerting_config, source_id):
    """Look up (source_type, source_id) from the config entry for *source_id*."""
    for entry in alerting_config.get("sources") or []:
        if (entry.get("id") or "default") == source_id:
            return entry.get("type", "remote_backups"), source_id
    return None, source_id


def _datastores_response(datastores, source_errors):
    """Return datastore JSON plus optional partial-source-failure metadata.

    The list-shaped body remains backwards-compatible.  The header lets the
    dashboard distinguish a temporarily unavailable source from datastores
    that were deliberately removed, and retain cached cards only for the
    former.  ASCII JSON keeps the HTTP header safe for arbitrary error text.
    """
    response = jsonify(datastores)
    if source_errors:
        response.headers["X-Source-Errors"] = json.dumps(
            source_errors, ensure_ascii=True, separators=(",", ":"),
        )
    return response


def _load_visual_alerting_config_or_500() -> "tuple[dict, tuple | None]":
    """Load the alerting config and translate validation errors into JSON 500.

    Returns ``(config, None)`` on success or ``({}, (response, status))`` when
    the ``sources`` list is invalid.  Callers early-return on error_response so
    the empty dict is never read.
    """
    try:
        return load_visual_alerting_config(), None
    except ValueError as e:
        return {}, (jsonify({"error": str(e)}), 500)


def _normalise_pbs_browser_namespaces(inventory: dict) -> list[dict]:
    """Translate PBS inventory groups into the frontend browser shape.

    The adapter returns groups with ``current_snapshots`` and an ISO
    ``last_backup_at``; the dashboard expects ``snapshots``, ``snapshot_count``,
    ``last_backup_iso`` and size-/file-display helpers.  Existing normalizers
    from [webui/normalizers.py](webui/normalizers.py) are reused for snapshots.
    """
    by_ns: dict = {}
    for group in inventory.get("groups") or []:
        ns = group.get("namespace") or ""
        by_ns.setdefault(ns, []).append(group)

    namespaces = []
    for ns in sorted(by_ns.keys(), key=lambda v: (v != "", v)):
        groups_in_ns = by_ns[ns]
        browser_groups = []
        for group in groups_in_ns:
            snapshots = []
            for raw_snap in group.get("current_snapshots") or []:
                enriched = {
                    **raw_snap,
                    "backup_type": group.get("backup_type"),
                    "backup_id": group.get("backup_id"),
                    "files": raw_snap.get("files") or [],
                }
                snapshots.append(normalize_backup_snapshot(enriched))

            comments = [s.get("comment") for s in snapshots if s.get("comment")]
            distinct_comments = []
            for comment in comments:
                if comment not in distinct_comments:
                    distinct_comments.append(comment)
            latest_comment = distinct_comments[0] if distinct_comments else None

            backup_type = group.get("backup_type")
            backup_id = str(group.get("backup_id", ""))
            display_name = group.get("display_name") or latest_comment or f"{backup_type}/{backup_id}"
            browser_groups.append({
                "backup_type": backup_type,
                "backup_id": backup_id,
                "group_key": f"{backup_type or 'other'}/{backup_id or 'unknown'}",
                "display_name": display_name,
                "last_backup": max(
                    (s["backup_time"] for s in snapshots if s.get("backup_time") is not None),
                    default=None,
                ),
                "last_backup_iso": group.get("last_backup_at"),
                "backup_count": group.get("backup_count", len(snapshots)),
                "comment": group.get("comment"),
                "latest_comment": latest_comment,
                "distinct_comments": distinct_comments,
                "snapshot_count": len(snapshots),
                "snapshots": snapshots,
            })

        namespaces.append({
            "ns": ns,
            "label": ns or "root",
            "comment": None,
            "group_count": len(browser_groups),
            "snapshot_count": sum(g["snapshot_count"] for g in browser_groups),
            "groups": browser_groups,
        })

    return namespaces


@app.route("/login", methods=["GET", "POST"])
@limiter.limit("10 per minute; 50 per hour")
def login():
    """Login page — only active when WEBUI_PASSWORD is configured."""
    if not auth_enabled():
        return redirect(url_for("index"))

    error = None
    if request.method == "POST":
        # Validate the per-form nonce to prevent login-CSRF before checking
        # the password. Constant-time compare for both checks.
        form_nonce = request.form.get("_nonce", "")
        session_nonce = session.get("login_nonce", "")
        nonce_valid = bool(form_nonce) and bool(session_nonce) and secrets.compare_digest(
            form_nonce, session_nonce
        )
        password_valid = secrets.compare_digest(
            request.form.get("password", ""), WEBUI_PASSWORD
        )
        if nonce_valid and password_valid:
            session.clear()
            session["authenticated"] = True
            session["csrf_token"] = secrets.token_hex(32)
            _audit("login_success")
            app.logger.info("LOGIN SUCCESS  ip=%s", request.remote_addr)
            return redirect(url_for("index"))
        _audit("login_failure")
        app.logger.warning(
            "LOGIN FAILURE  ip=%s  x-forwarded-for=%r  x-real-ip=%r",
            request.remote_addr,
            request.headers.get("X-Forwarded-For", ""),
            request.headers.get("X-Real-IP", ""),
        )
        error = "Invalid password"

    nonce = secrets.token_hex(16)
    session["login_nonce"] = nonce
    return render_template("login.html", error=error, nonce=nonce)


@app.route("/logout", methods=["POST"])
def logout():
    """Destroy the current session."""
    _audit("logout")
    session.clear()
    return redirect(url_for("login") if auth_enabled() else url_for("index"))


@app.route("/")
@require_auth
def index():
    csrf_token = _get_or_create_csrf_token() if auth_enabled() else ""
    return render_template("index.html", csrf_token=csrf_token, auth_enabled=auth_enabled())


@app.route("/api/datastores/metrics")
@require_auth
def get_datastores_metrics():
    """Fetch frequently-changing datastore data for lightweight auto-refresh.

    Compared to /api/datastores this endpoint skips:
      - per-datastore rescale-log (saves N API calls)
      - live backup-inventory fetch in alerting (saves N × 5+ API calls)

    It still calls the per-datastore detail endpoint so that gc, verification
    and replication sync times are current.  Alerting is evaluated against the
    persisted local state rather than a fresh inventory.
    """
    alerting_config, error_response = _load_visual_alerting_config_or_500()
    if error_response is not None:
        return error_response
    alerting_state, state_source = load_visual_alerting_state()
    group_rules, rules_source = load_visual_group_rules()
    adapters, source_errors = _build_adapters(alerting_config)
    if not adapters:
        return jsonify({"error": "No sources configured."}), 502

    datastores_with_source: list = []
    for source_id, adapter in adapters.items():
        try:
            source_datastores = adapter.fetch_datastores()
        except (requests.RequestException, RuntimeError, SourceConnectionError) as e:
            source_errors[source_id] = str(e)
            continue
        src_type, _ = _source_meta(alerting_config, source_id)
        for ds in source_datastores:
            datastores_with_source.append((ds, adapter, source_id, src_type))

    if not datastores_with_source and source_errors:
        last_error = next(iter(source_errors.values()))
        return jsonify({"error": f"API unreachable: {last_error}"}), 502

    enriched = []
    detail_by_id: dict = {}
    fetched_datastore_ids: set = set()
    for detail, _adapter, src_id, src_type in datastores_with_source:
        ds_id = detail.get("id", "")
        if ds_id:
            detail_by_id[ds_id] = detail
            fetched_datastore_ids.add(ds_id)

        metrics = detail.get("metrics") or {}
        gc = detail.get("gc") or {}
        verification = detail.get("verification") or {}
        autoscaling = detail.get("autoscaling") or {}
        replication = detail.get("replication") or {}
        autoscaling_projection = (
            _storage_analytics.compute_autoscaling_info(
                detail.get("size_gb"),
                metrics.get("used_bytes"),
                autoscaling,
            )
            if src_type != "pbs"
            else None
        )

        health = "healthy"
        issues = []
        used_pct = metrics.get("used_percent", 0)
        warn_pct = alerting_config["thresholds"]["storage_warn_percent"]
        crit_pct = alerting_config["thresholds"]["storage_crit_percent"]
        if used_pct >= crit_pct:
            health = "critical"
            issues.append(f"Storage at {used_pct}%")
        elif used_pct >= warn_pct:
            health = "warning"
            issues.append(f"Storage at {used_pct}%")

        if gc.get("status") == "error":
            health = "critical"
            issues.append("GC failed")
        elif gc.get("status") == "never":
            health = "warning"
            issues.append("GC never ran")

        if verification.get("status") == "error":
            health = "critical"
            issues.append("Verification failed")
        elif verification.get("status") == "never":
            health = "warning"
            issues.append("Verification never ran")

        visual_alerting = build_visual_alerting(
            detail,
            alerting_config,
            alerting_state,
            group_rules,
            rules_source,
            fetch_inventory=False,
        )
        if visual_alerting["health"] == "critical":
            health = "critical"
        elif visual_alerting["health"] == "warning" and health != "critical":
            health = "warning"

        enriched.append({
            "id": ds_id,
            "source_type": src_type or "remote_backups",
            "source_id": src_id,
            "size_gb": detail.get("size_gb", 0),
            "health": health,
            "issues": issues,
            "metrics": {
                "used_bytes": metrics.get("used_bytes", 0),
                "available_bytes": metrics.get("available_bytes", 0),
                "used_percent": used_pct,
                "storage_warn_percent": warn_pct,
                "storage_crit_percent": crit_pct,
                "backup_count": metrics.get("backup_count", 0),
                "used_human": format_bytes(metrics.get("used_bytes")),
                "available_human": format_bytes(metrics.get("available_bytes")),
                "total_human": format_bytes(
                    (metrics.get("used_bytes") or 0) + (metrics.get("available_bytes") or 0)
                ),
            },
            "autoscaling": {
                "enabled": autoscaling.get("enabled", False),
                "scale_up_only": autoscaling.get("scale_up_only", False),
                "lower_threshold": autoscaling.get("lower_threshold_percent", 0),
                "upper_threshold": autoscaling.get("upper_threshold_percent", 0),
                "projection": autoscaling_projection,
            },
            "gc": {
                "status": gc.get("status", "unknown"),
                "last_run": gc.get("last_run"),
                "last_run_ago": time_ago(gc.get("last_run")),
                "next_scheduled": gc.get("next_scheduled"),
                "next_in": time_until(gc.get("next_scheduled")),
            },
            "verification": {
                "status": verification.get("status", "unknown"),
                "last_run": verification.get("last_run"),
                "last_run_ago": time_ago(verification.get("last_run")),
                "next_scheduled": verification.get("next_scheduled"),
                "next_in": time_until(verification.get("next_scheduled")),
            },
            "replication": {
                "enabled": replication.get("enabled", False),
                "factor": replication.get("factor", 0),
                "last_sync": replication.get("last_sync"),
                "next_sync": replication.get("next_sync"),
                "interval_minutes": replication.get("interval_minutes", 0),
            },
            "alerting": {
                **visual_alerting,
                "state_source": state_source,
            },
        })

    _finalize_pass2(
        enriched, detail_by_id, alerting_config, alerting_state,
        fetched_datastore_ids,
    )
    return _datastores_response(enriched, source_errors)


@app.route("/api/datastores")
@require_auth
def get_datastores():
    """Fetch all datastores with full details."""
    rescale_range = request.args.get("rescale_range", "30d")
    if rescale_range not in RESCALE_RANGE_ALLOWED:
        allowed = ", ".join(RESCALE_RANGE_ALLOWED)
        return jsonify({"error": f"Invalid rescale_range. Allowed: {allowed}."}), 400
    alerting_config, error_response = _load_visual_alerting_config_or_500()
    if error_response is not None:
        return error_response
    alerting_state, state_source = load_visual_alerting_state()
    group_rules, rules_source = load_visual_group_rules()
    rescale_cutoff = _rescale_range_cutoff(rescale_range)
    adapters, source_errors = _build_adapters(alerting_config)
    if not adapters:
        return jsonify({"error": "No sources configured."}), 502

    datastores_with_source: list = []
    for source_id, adapter in adapters.items():
        try:
            source_datastores = adapter.fetch_datastores()
        except (requests.RequestException, RuntimeError, SourceConnectionError) as e:
            source_errors[source_id] = str(e)
            continue
        src_type, _ = _source_meta(alerting_config, source_id)
        for ds in source_datastores:
            datastores_with_source.append((ds, adapter, source_id, src_type))

    if not datastores_with_source and source_errors:
        last_error = next(iter(source_errors.values()))
        return jsonify({"error": f"API unreachable: {last_error}"}), 502

    enriched = []
    detail_by_id: dict = {}
    fetched_datastore_ids: set = set()
    for detail, adapter, src_id, src_type in datastores_with_source:
        ds_id = detail.get("id", "")
        if ds_id:
            detail_by_id[ds_id] = detail
            fetched_datastore_ids.add(ds_id)

        local_ds_state = alerting_state.get("datastores", {}).get(ds_id, {})

        # Prefer the locally-persisted rescale history (merged by the alerting
        # daemon on every poll). Upstream API only serves ~30 days; local state
        # grows beyond that from the moment the daemon starts recording.
        local_history = local_ds_state.get("rescale_history") or []
        if local_history:
            rescale_log = _filter_rescale_history(local_history, rescale_cutoff)
            rescale_history_source = "local"
        else:
            try:
                rescale_log = adapter.fetch_rescale_log(ds_id)
            except (requests.RequestException, RuntimeError, SourceConnectionError):
                rescale_log = []
            rescale_history_source = "api"

        metrics = detail.get("metrics") or {}
        gc = detail.get("gc") or {}
        verification = detail.get("verification") or {}
        prune = detail.get("prune") or {}
        autoscaling = detail.get("autoscaling") or {}
        immutable = detail.get("immutable_backup") or {}
        replication = detail.get("replication") or {}

        # Determine overall health
        health = "healthy"
        issues = []
        used_pct = metrics.get("used_percent", 0)
        warn_pct = alerting_config["thresholds"]["storage_warn_percent"]
        crit_pct = alerting_config["thresholds"]["storage_crit_percent"]
        if used_pct >= crit_pct:
            health = "critical"
            issues.append(f"Storage at {used_pct}%")
        elif used_pct >= warn_pct:
            health = "warning"
            issues.append(f"Storage at {used_pct}%")

        if gc.get("status") == "error":
            health = "critical"
            issues.append("GC failed")
        elif gc.get("status") == "never":
            health = "warning"
            issues.append("GC never ran")

        if verification.get("status") == "error":
            health = "critical"
            issues.append("Verification failed")
        elif verification.get("status") == "never":
            health = "warning"
            issues.append("Verification never ran")

        visual_alerting = build_visual_alerting(
            detail,
            alerting_config,
            alerting_state,
            group_rules,
            rules_source,
            adapter=adapter,
            evaluate_schedules=False,
        )
        if visual_alerting["health"] == "critical":
            health = "critical"
        elif visual_alerting["health"] == "warning" and health != "critical":
            health = "warning"

        enriched.append({
            "id": ds_id,
            "name": detail.get("name", "Unknown"),
            "source_type": src_type or local_ds_state.get("source_type") or "remote_backups",
            "source_id": src_id or local_ds_state.get("source_id") or "default",
            "size_gb": detail.get("size_gb", 0),
            "created_at": detail.get("created_at", ""),
            "health": health,
            "issues": issues,
            "metrics": {
                "used_bytes": metrics.get("used_bytes", 0),
                "available_bytes": metrics.get("available_bytes", 0),
                "used_percent": used_pct,
                "storage_warn_percent": warn_pct,
                "storage_crit_percent": crit_pct,
                "backup_count": metrics.get("backup_count", 0),
                "used_human": format_bytes(metrics.get("used_bytes")),
                "available_human": format_bytes(metrics.get("available_bytes")),
                "total_human": format_bytes(
                    (metrics.get("used_bytes") or 0) + (metrics.get("available_bytes") or 0)
                ),
            },
            "gc": {
                "status": gc.get("status", "unknown"),
                "last_run": gc.get("last_run"),
                "last_run_ago": time_ago(gc.get("last_run")),
                "next_scheduled": gc.get("next_scheduled"),
                "next_in": time_until(gc.get("next_scheduled")),
            },
            "verification": {
                "status": verification.get("status", "unknown"),
                "last_run": verification.get("last_run"),
                "last_run_ago": time_ago(verification.get("last_run")),
                "next_scheduled": verification.get("next_scheduled"),
                "next_in": time_until(verification.get("next_scheduled")),
            },
            "prune": {
                "schedule": prune.get("schedule", "N/A"),
                "keep_last": prune.get("keep_last", 0),
                "keep_hourly": prune.get("keep_hourly", 0),
                "keep_daily": prune.get("keep_daily", 0),
                "keep_weekly": prune.get("keep_weekly", 0),
                "keep_monthly": prune.get("keep_monthly", 0),
                "keep_yearly": prune.get("keep_yearly", 0),
                "jobs": prune.get("jobs") or [],
            },
            "autoscaling": {
                "enabled": autoscaling.get("enabled", False),
                "scale_up_only": autoscaling.get("scale_up_only", False),
                "lower_threshold": autoscaling.get("lower_threshold_percent", 0),
                "upper_threshold": autoscaling.get("upper_threshold_percent", 0),
                "projection": (
                    _storage_analytics.compute_autoscaling_info(
                        detail.get("size_gb"),
                        metrics.get("used_bytes"),
                        autoscaling,
                    )
                    if src_type != "pbs"
                    else None
                ),
            },
            "immutable_backup": {
                "enabled": immutable.get("enabled", False),
                "disable_requested": immutable.get("disable_requested", False),
            },
            "replication": {
                "enabled": replication.get("enabled", False),
                "factor": replication.get("factor", 0),
                "last_sync": replication.get("last_sync"),
                "next_sync": replication.get("next_sync"),
                "interval_minutes": replication.get("interval_minutes", 0),
            },
            "alerting": {
                **visual_alerting,
                "state_source": state_source,
            },
            "rescale_log": rescale_log,
            "rescale_history_source": rescale_history_source,
        })

    _finalize_pass2(
        enriched, detail_by_id, alerting_config, alerting_state,
        fetched_datastore_ids,
    )
    return _datastores_response(enriched, source_errors)


@app.route("/api/alerting/group-rule", methods=["POST"])
@require_auth
@require_csrf
@limiter.limit("30 per minute")
def save_group_rule():
    guard = read_only_guard()
    if guard:
        return guard
    """Persist a manual or locked schedule rule for one backup group."""
    payload = request.get_json(silent=True) or {}

    try:
        _validate_group_rule_payload(payload)
    except ValueError as exc:
        return jsonify({"error": str(exc)}), 400

    datastore_id = payload.get("datastore_id") or ""
    namespace = payload.get("namespace") or ""
    backup_type = payload.get("backup_type") or ""
    backup_id = str(payload.get("backup_id", ""))
    if not datastore_id or not backup_type or not backup_id:
        return jsonify({"error": "Missing datastore_id, backup_type or backup_id."}), 400

    rule_key = alert_monitor.make_rule_key(datastore_id, namespace, backup_type, backup_id)
    group_rules = load_visual_group_rules()[0]
    existing_rule = group_rules.setdefault("groups", {}).get(rule_key)
    rule = alert_monitor.normalize_group_rule(existing_rule)

    schedule_kind = payload.get("schedule_kind")
    if schedule_kind not in {"daily", "weekly", "interval", "none"}:
        return jsonify({"error": "schedule_kind must be daily, weekly, interval or none."}), 400

    daily_slots = alert_monitor.normalize_daily_slots(payload.get("daily_slots"))
    weekly_slots = alert_monitor.normalize_weekly_slots(payload.get("weekly_slots"))
    interval_minutes = alert_monitor.coerce_int(payload.get("interval_minutes"))
    if schedule_kind == "daily" and not daily_slots:
        return jsonify({"error": "At least one daily slot is required."}), 400
    if schedule_kind == "weekly" and not weekly_slots:
        return jsonify({"error": "At least one weekly slot is required."}), 400
    if schedule_kind == "interval" and (interval_minutes is None or interval_minutes <= 0):
        return jsonify({"error": "interval_minutes must be a positive number."}), 400

    rule.update({
        "datastore_id": datastore_id,
        "namespace": namespace,
        "backup_type": backup_type,
        "backup_id": backup_id,
        "display_name": payload.get("display_name") or rule.get("display_name"),
        "locked": bool(payload.get("locked", False)),
        "schedule_kind": schedule_kind,
        "timezone": payload.get("timezone") or rule.get("timezone") or "local",
        "daily_slots": daily_slots if schedule_kind == "daily" else [],
        "weekly_slots": weekly_slots if schedule_kind == "weekly" else [],
        "interval_minutes": interval_minutes if schedule_kind == "interval" else None,
        "interval_anchor_minute": alert_monitor.coerce_int(payload.get("interval_anchor_minute")) if schedule_kind == "interval" else None,
        "updated_at": datetime.now(UTC).isoformat(),
        "updated_by": "user",
    })
    group_rules["groups"][rule_key] = alert_monitor.normalize_group_rule(rule)
    alert_monitor.save_group_rules(group_rules)
    _audit("group_rule_save", rule_key=rule_key, locked=rule.get("locked"), schedule_kind=schedule_kind)

    managed_link_hint = None
    try:
        alerting_cfg_for_hint = load_visual_alerting_config()
        alerting_state_for_hint, _ = load_visual_alerting_state()
        managed = _collect_managed_target_groups(
            alerting_cfg_for_hint or {}, alerting_state_for_hint or {},
        )
        group_key = alert_monitor.make_group_key(namespace, backup_type, backup_id)
        if (datastore_id, group_key) in managed:
            managed_link_hint = (
                "This backup group is managed by a push-sync-link; "
                "missed-backup schedule alerts for it are suppressed in favour "
                "of the link's own push-sync alerts."
            )
    except (ValueError, OSError):
        managed_link_hint = None

    response = {
        "ok": True,
        "rule_key": rule_key,
        "rule": group_rules["groups"][rule_key],
    }
    if managed_link_hint:
        response["hint"] = managed_link_hint
    return jsonify(response)


@app.route("/api/alerting/ignore-group", methods=["POST"])
@require_auth
@require_csrf
@limiter.limit("30 per minute")
def ignore_group():
    guard = read_only_guard()
    if guard:
        return guard
    """Persist one backup group in the active ignored_groups config."""
    payload = request.get_json(silent=True) or {}
    try:
        _validators._validate_ignore_group_payload(payload)
    except ValueError as exc:
        return jsonify({"error": str(exc)}), 400
    datastore_id = payload.get("datastore_id") or ""
    namespace = payload.get("namespace") or ""
    backup_type = payload.get("backup_type") or ""
    backup_id = str(payload.get("backup_id", ""))
    if not datastore_id or not backup_type or not backup_id:
        return jsonify({"error": "Missing datastore_id, backup_type or backup_id."}), 400

    expires_at_raw = payload.get("expires_at") or None
    expires_at_normalized = None
    if expires_at_raw:
        expires_at_normalized = alert_monitor._parse_expires_at(expires_at_raw)
        if not expires_at_normalized:
            return jsonify({"error": "Invalid expires_at timestamp."}), 400
        if alert_monitor._is_expired(expires_at_normalized):
            return jsonify({"error": "expires_at must be in the future."}), 400

    raw_config, err = _load_alerting_config()
    if err:
        return err

    ignored_group = {
        "datastore_id": datastore_id,
        "namespace": namespace,
        "backup_type": backup_type,
        "backup_id": backup_id,
        "display_name": payload.get("display_name") or None,
        "expires_at": expires_at_normalized,
    }
    normalized_ignored_groups = alert_monitor.normalize_ignored_groups(raw_config.get("ignored_groups"))
    already_exists = False
    for idx, entry in enumerate(normalized_ignored_groups):
        if (
            entry.get("datastore_id") == ignored_group["datastore_id"]
            and entry.get("namespace") == ignored_group["namespace"]
            and entry.get("backup_type") == ignored_group["backup_type"]
            and entry.get("backup_id") == ignored_group["backup_id"]
        ):
            already_exists = True
            normalized_ignored_groups[idx] = ignored_group  # update expires_at in place
            break
    if not already_exists:
        normalized_ignored_groups.append(ignored_group)

    raw_config["ignored_groups"] = normalized_ignored_groups
    _write_json_atomic(ALERTING_CONFIG_PATH, raw_config)

    rule_key = alert_monitor.make_rule_key(datastore_id, namespace, backup_type, backup_id)
    group_rules = load_visual_group_rules()[0]
    if rule_key in group_rules.get("groups", {}):
        del group_rules["groups"][rule_key]
        alert_monitor.save_group_rules(group_rules)

    rule_key_ig = alert_monitor.make_rule_key(datastore_id, namespace, backup_type, backup_id)
    _audit("ignore_group", rule_key=rule_key_ig, already_existed=already_exists)
    return jsonify({
        "ok": True,
        "ignored_group": ignored_group,
        "already_exists": already_exists,
    })


@app.route("/api/alerting/unignore-group", methods=["POST"])
@require_auth
@require_csrf
@limiter.limit("30 per minute")
def unignore_group():
    """Remove a backup group from the ignored_groups list in config."""
    guard = read_only_guard()
    if guard:
        return guard
    payload = request.get_json(silent=True) or {}
    try:
        _validators._validate_ignore_group_payload(payload)
    except ValueError as exc:
        return jsonify({"error": str(exc)}), 400
    datastore_id = payload.get("datastore_id") or ""
    namespace = payload.get("namespace") or ""
    backup_type = payload.get("backup_type") or ""
    backup_id = str(payload.get("backup_id", ""))
    if not datastore_id or not backup_type or not backup_id:
        return jsonify({"error": "Missing datastore_id, backup_type or backup_id."}), 400

    raw_config, err = _load_alerting_config()
    if err:
        return err

    normalized = alert_monitor.normalize_ignored_groups(raw_config.get("ignored_groups"))
    new_list = [
        ig for ig in normalized
        if not (
            (ig.get("datastore_id") or "") == datastore_id
            and (ig.get("namespace") or "") == namespace
            and (ig.get("backup_type") or "") == backup_type
            and (ig.get("backup_id") or "") == backup_id
        )
    ]
    raw_config["ignored_groups"] = new_list
    _write_json_atomic(ALERTING_CONFIG_PATH, raw_config)

    removed_count = len(normalized) - len(new_list)
    rule_key_un = alert_monitor.make_rule_key(datastore_id, namespace, backup_type, backup_id)
    _audit("unignore_group", rule_key=rule_key_un, removed_count=removed_count)
    return jsonify({"ok": True, "removed": removed_count})


@app.route("/api/alerting/acknowledge-alarm", methods=["POST"])
@require_auth
@require_csrf
@limiter.limit("30 per minute")
def acknowledge_alarm():
    """Record a user acknowledgement for an active alarm.

    The acknowledgement either expires at a given ISO 8601 timestamp or stays
    in force until the alarm resolves (``until_resolved=true``), which is
    detected automatically in the next monitoring cycle.
    """
    guard = read_only_guard()
    if guard:
        return guard
    payload = request.get_json(silent=True) or {}
    try:
        _validators._validate_acknowledge_payload(payload)
    except ValueError as exc:
        return jsonify({"error": str(exc)}), 400

    alert_key = payload["alert_key"].strip()
    until_resolved = bool(payload.get("until_resolved"))
    expires_at_raw = payload.get("expires_at") or None
    expires_at_normalized = None
    if expires_at_raw:
        expires_at_normalized = alert_monitor._parse_expires_at(expires_at_raw)
        if not expires_at_normalized:
            return jsonify({"error": "Invalid expires_at timestamp."}), 400
        if alert_monitor._is_expired(expires_at_normalized):
            return jsonify({"error": "expires_at must be in the future."}), 400

    state = _load_alerting_state_for_write()
    acks = state.setdefault("acknowledged_alerts", {})
    entry = {
        "expires_at": expires_at_normalized,
        "until_resolved": until_resolved,
        "acknowledged_at": datetime.now(UTC).isoformat(),
        "note": (payload.get("note") or None),
        "title": (payload.get("title") or None),
    }
    acks[alert_key] = entry
    _write_json_atomic(ALERTING_STATE_PATH, state)

    _audit(
        "acknowledge_alarm",
        alert_key=alert_key,
        until_resolved=until_resolved,
        expires_at=expires_at_normalized,
    )
    return jsonify({"ok": True, "acknowledgement": entry})


@app.route("/api/alerting/unacknowledge-alarm", methods=["POST"])
@require_auth
@require_csrf
@limiter.limit("30 per minute")
def unacknowledge_alarm():
    """Remove a user acknowledgement for a specific alarm."""
    guard = read_only_guard()
    if guard:
        return guard
    payload = request.get_json(silent=True) or {}
    alert_key = payload.get("alert_key") if isinstance(payload, dict) else None
    if not isinstance(alert_key, str) or not alert_key.strip():
        return jsonify({"error": "alert_key must be a non-empty string."}), 400
    alert_key = alert_key.strip()

    state = _load_alerting_state_for_write()
    acks = state.get("acknowledged_alerts") or {}
    removed = acks.pop(alert_key, None) is not None
    if removed:
        state["acknowledged_alerts"] = acks
        _write_json_atomic(ALERTING_STATE_PATH, state)

    _audit("unacknowledge_alarm", alert_key=alert_key, removed=removed)
    return jsonify({"ok": True, "removed": removed})


@app.route("/api/webui/info")
@require_auth
def webui_info():
    """Return web UI metadata (read-only flag, paths, version) for the frontend."""
    # Detect Docker environment
    is_docker = os.path.exists("/.dockerenv") or os.environ.get("DOCKER_ENV") == "true"

    # Read VERSION file
    version = "unknown"
    version_path = PROJECT_ROOT / "VERSION"
    if version_path.exists():
        version = version_path.read_text().strip()

    info: dict = {
        "read_only": WEBUI_READ_ONLY,
        "is_docker": is_docker,
        "version": version,
    }
    if not WEBUI_HIDE_SERVER_PATHS:
        info["alerting_path"] = str(PROJECT_ROOT / "alerting")
        info["python_executable"] = sys.executable
    return jsonify(info)


@app.route("/api/alerting/config")
@require_auth
def get_alerting_config():
    """Return the current alerting configuration with secrets redacted."""
    cfg = load_visual_alerting_config()
    return jsonify({
        "config": _redact_config(cfg),
        "source_env_status": _source_env_status(cfg),
        "read_only": WEBUI_READ_ONLY,
    })


@app.route("/api/alerting/config", methods=["POST"])
@require_auth
@require_csrf
@limiter.limit("30 per minute")
def save_alerting_config():
    """Persist user-supplied changes to alerting/config.json."""
    guard = read_only_guard()
    if guard:
        return guard

    payload = request.get_json(silent=True) or {}

    try:
        _validate_config_payload(payload)
    except ValueError as exc:
        return jsonify({"error": str(exc)}), 400

    raw_config, err = _load_alerting_config()
    if err:
        return err

    validated_sources = None
    if "sources" in payload:
        try:
            validated_sources = _validators._validate_sources_payload(
                payload["sources"],
                legacy_api_base=raw_config.get("api_base") or alert_monitor.DEFAULT_CONFIG.get("api_base"),
            )
        except ValueError as exc:
            return jsonify({"error": str(exc)}), 400

    validated_sync_links = None
    if "sync_links" in payload:
        try:
            validated_sync_links = _validators._validate_sync_links_payload(
                payload["sync_links"], alert_monitor.coerce_int,
            )
        except ValueError as exc:
            return jsonify({"error": str(exc)}), 400

        # Preserve created_at from stored entries; stamp new entries with
        # the current UTC time so historical baseline calculations work.
        existing_created_at: dict[str, str] = {}
        for entry in raw_config.get("sync_links") or []:
            if isinstance(entry, dict) and entry.get("id") and entry.get("created_at"):
                existing_created_at[entry["id"]] = entry["created_at"]

        now_iso = datetime.now(UTC).isoformat()
        for link in validated_sync_links:
            if link.get("created_at"):
                continue
            prior = existing_created_at.get(link["id"])
            link["created_at"] = prior if prior else now_iso

    for key in ("ntfy_url", "ntfy_topic", "heartbeat_url", "heartbeat_fail_url"):
        if key in payload:
            raw_config[key] = str(payload[key])
    # ntfy_token: only update when the user submitted a real value, not the
    # redaction sentinel. Submitting an empty string clears the stored token.
    if "ntfy_token" in payload:
        submitted = str(payload["ntfy_token"])
        if submitted != _TOKEN_SENTINEL:
            raw_config["ntfy_token"] = submitted

    if "alert_cooldown_minutes" in payload:
        val = alert_monitor.coerce_int(payload["alert_cooldown_minutes"])
        if val is not None and val >= 0:
            raw_config["alert_cooldown_minutes"] = val

    if "daemon_interval_seconds" in payload:
        val = alert_monitor.coerce_int(payload["daemon_interval_seconds"])
        if val is not None and val >= 60:  # Minimum 1 minute
            raw_config["daemon_interval_seconds"] = val

    if "thresholds" in payload and isinstance(payload["thresholds"], dict):
        raw_thr = raw_config.setdefault("thresholds", {})
        for k in ("storage_warn_percent", "storage_crit_percent", "gc_max_age_hours", "verification_max_age_days"):
            if k in payload["thresholds"]:
                val = alert_monitor.coerce_int(payload["thresholds"][k])
                if val is not None and val > 0:
                    raw_thr[k] = val
        if "replication_stale_multiplier" in payload["thresholds"]:
            try:
                mult_val = float(payload["thresholds"]["replication_stale_multiplier"])
            except (TypeError, ValueError):
                mult_val = None
            if mult_val is not None and mult_val > 1.0:
                raw_thr["replication_stale_multiplier"] = mult_val
        if "replication_stale_grace_minutes" in payload["thresholds"]:
            val = alert_monitor.coerce_int(payload["thresholds"]["replication_stale_grace_minutes"])
            if val is not None and val >= 0:
                raw_thr["replication_stale_grace_minutes"] = val

    if "quiet_hours" in payload and isinstance(payload["quiet_hours"], dict):
        raw_qh = raw_config.setdefault("quiet_hours", {})
        qh = payload["quiet_hours"]
        if "enabled" in qh:
            raw_qh["enabled"] = bool(qh["enabled"])
        for str_key in ("start", "end"):
            if str_key in qh:
                raw_qh[str_key] = str(qh[str_key])
        if "min_priority" in qh:
            val = alert_monitor.coerce_int(qh["min_priority"])
            if val is not None:
                raw_qh["min_priority"] = val

    if "schedule_learning" in payload and isinstance(payload["schedule_learning"], dict):
        raw_sl = raw_config.setdefault("schedule_learning", {})
        sl = payload["schedule_learning"]
        if "enabled" in sl:
            raw_sl["enabled"] = bool(sl["enabled"])
        if "timezone" in sl:
            raw_sl["timezone"] = str(sl["timezone"])
        if "downgrade_when_offschedule" in sl:
            raw_sl["downgrade_when_offschedule"] = bool(sl["downgrade_when_offschedule"])
        for int_key in ("history_window_days", "min_occurrences", "time_tolerance_minutes",
                        "due_grace_minutes", "stale_after_days", "snapshot_retention_count",
                        "observed_snapshot_history_max"):
            if int_key in sl:
                val = alert_monitor.coerce_int(sl[int_key])
                if val is not None and val > 0:
                    raw_sl[int_key] = val

    if "storage_history" in payload and isinstance(payload["storage_history"], dict):
        raw_sh = raw_config.setdefault("storage_history", {})
        sh = payload["storage_history"]
        for int_key in ("raw_retention_days", "hourly_retention_days", "sixhour_retention_days"):
            if int_key in sh:
                val = alert_monitor.coerce_int(sh[int_key])
                if val is not None and val > 0:
                    raw_sh[int_key] = val
        if "daily_retention_days" in sh:
            raw_val = sh["daily_retention_days"]
            if raw_val is None or raw_val == "":
                raw_sh["daily_retention_days"] = None
            else:
                val = alert_monitor.coerce_int(raw_val)
                if val is not None and val > 0:
                    raw_sh["daily_retention_days"] = val
        if "min_sample_interval_seconds" in sh:
            val = alert_monitor.coerce_int(sh["min_sample_interval_seconds"])
            if val is not None and val >= 60:
                raw_sh["min_sample_interval_seconds"] = val
        if "rescale_history_max_entries" in sh:
            val = alert_monitor.coerce_int(sh["rescale_history_max_entries"])
            if val is not None and val > 0:
                raw_sh["rescale_history_max_entries"] = val

    if "notification_priorities" in payload and isinstance(payload["notification_priorities"], dict):
        raw_np = raw_config.setdefault("notification_priorities", {})
        for sev in ("warning", "critical"):
            if sev in payload["notification_priorities"]:
                val = alert_monitor.coerce_int(payload["notification_priorities"][sev])
                if val is not None and 1 <= val <= 5:
                    raw_np[sev] = val
        if "per_alert" in payload["notification_priorities"] and isinstance(
            payload["notification_priorities"]["per_alert"], dict
        ):
            raw_pa = raw_np.setdefault("per_alert", {})
            for type_key, val in payload["notification_priorities"]["per_alert"].items():
                if val is None or val == "":
                    raw_pa.pop(type_key, None)
                elif val == "ignore":
                    raw_pa[type_key] = "ignore"
                else:
                    v = alert_monitor.coerce_int(val)
                    if v is not None and 1 <= v <= 5:
                        raw_pa[type_key] = v

    if "status_feed" in payload and isinstance(payload["status_feed"], dict):
        raw_sf = raw_config.setdefault("status_feed", {})
        sf = payload["status_feed"]
        if "enabled" in sf:
            raw_sf["enabled"] = bool(sf["enabled"])
        if "url" in sf:
            raw_sf["url"] = str(sf["url"])
        for int_key, lo, hi in (
            ("cache_minutes", 1, 1440),
            ("lookback_minutes", 5, 10080),
        ):
            if int_key in sf:
                val = alert_monitor.coerce_int(sf[int_key])
                if val is not None and lo <= val <= hi:
                    raw_sf[int_key] = val
        if "default_host" in sf:
            raw_sf["default_host"] = str(sf["default_host"]).strip()

    if "host_overrides" in payload and isinstance(payload["host_overrides"], list):
        raw_config["host_overrides"] = [
            {
                "datastore_id": str(entry["datastore_id"]).strip(),
                "namespace": str(entry.get("namespace", "")).strip(),
                "host": str(entry["host"]).strip(),
            }
            for entry in payload["host_overrides"]
        ]

    if validated_sources is not None:
        raw_config["sources"] = validated_sources

    if validated_sync_links is not None:
        raw_config["sync_links"] = validated_sync_links

    _write_json_atomic(ALERTING_CONFIG_PATH, raw_config)

    changed_keys = [k for k in payload if k != "ntfy_token"]
    _audit("config_save", changed_keys=changed_keys)
    return jsonify({"ok": True})


@app.route("/api/alerting/sources/<source_id>/pbs-sync-jobs")
@require_auth
@limiter.limit("30 per minute")
def alerting_pbs_sync_jobs(source_id: str):
    """List push-direction PBS sync jobs for a source (Import-from-PBS wizard).

    Returns ``{"jobs": [...]}`` when the source exists and is of type ``pbs``,
    pre-shaped to populate a new ``sync_links`` entry: ``source_datastore_id``
    (``pbs:<source_id>:<store>``), ``source_namespace``, ``target_namespace``,
    ``max_depth``, ``transfer_last``, ``group_filter``, ``remove_vanished``,
    ``pbs_sync_job_id`` and the raw ``schedule`` string. The target datastore
    and ``exclude_namespaces`` must still be supplied by the operator.

    Graceful degradation: PBS 401/403/404 (token lacks permissions, old PBS)
    yields an empty list rather than an error so the wizard reports "no push
    jobs found" instead of blocking the user.
    """
    alerting_config, error_response = _load_visual_alerting_config_or_500()
    if error_response is not None:
        return error_response
    adapters, _ = _build_adapters(alerting_config)
    adapter = adapters.get(source_id)
    if adapter is None:
        return jsonify({"error": f"Unknown source {source_id!r}"}), 404
    if not isinstance(adapter, PbsAdapter):
        return jsonify({
            "error": f"Source {source_id!r} is not a PBS source",
        }), 400
    try:
        raw_jobs = adapter.fetch_sync_jobs()
    except requests.HTTPError as e:
        code = e.response.status_code if e.response is not None else 0
        return jsonify({
            "error": f"PBS /config/sync returned HTTP {code}",
        }), 502
    except (SourceConnectionError, requests.RequestException, RuntimeError) as e:
        return jsonify({"error": f"PBS unreachable: {e}"}), 502

    jobs_payload = []
    for job in raw_jobs or []:
        store = job.get("store") or ""
        if not store:
            continue
        jobs_payload.append({
            "id": job.get("id") or "",
            "comment": job.get("comment") or "",
            "schedule": job.get("schedule") or "",
            "enabled": bool(job.get("enabled", True)),
            "remove_vanished": bool(job.get("remove_vanished")),
            "preview": {
                "source_datastore_id": f"pbs:{source_id}:{store}",
                "source_namespace": job.get("ns", "") or "",
                "target_namespace": job.get("remote_ns", "") or "",
                "max_depth": job.get("max_depth"),
                "transfer_last": job.get("transfer_last"),
                "group_filter": job.get("group_filter") or [],
                "remove_vanished": bool(job.get("remove_vanished")),
                "pbs_sync_job_id": job.get("id") or "",
                "schedule_raw": job.get("schedule") or "",
                "remote": job.get("remote") or "",
                "remote_store": job.get("remote_store") or "",
            },
        })
    return jsonify({"jobs": jobs_payload})


@app.route("/api/alerting/sync-links/preview")
@require_auth
def alerting_sync_links_preview():
    """Return push-sync-link states + alerts from persisted state (or live).

    By default (no ``live`` query param), replays the sync-link engine against
    ``alerting/state.json`` with zero outbound HTTP calls. When ``?live=1`` is
    passed (e.g. via the WebUI's "Refresh status" button), polls only the
    sources referenced by enabled sync links in memory (never persisting to
    disk) so operators see up-to-the-second source/target snapshots and status.
    """
    alerting_config, error_response = _load_visual_alerting_config_or_500()
    if error_response is not None:
        return error_response
    alerting_state, _ = load_visual_alerting_state()

    sync_links_cfg = alerting_config.get("sync_links") or []
    live = request.args.get("live", "").strip().lower() in ("1", "true", "yes")

    from alerting.sync_links import _tzinfo_for
    from alerting.sync_links import evaluate_sync_links as _eval_sl

    source_errors: dict[str, str] = {}
    pbs_sync_runtime = None

    if live:
        needed_ds_ids = {
            ds_id
            for link in sync_links_cfg
            if link.get("enabled", True)
            for ds_id in (
                link.get("source_datastore_id"),
                link.get("target_datastore_id"),
            )
            if ds_id
        }
        fetched_datastore_ids: set[str] = set()
        if needed_ds_ids:
            group_rules, _ = load_visual_group_rules()
            adapters, adapter_errors = _build_adapters(alerting_config)
            source_errors.update(adapter_errors)

            ds_states_existing = alerting_state.get("datastores") or {}
            needed_source_ids: set[str] = set()
            for ds_id in needed_ds_ids:
                if isinstance(ds_id, str) and ds_id.startswith("pbs:"):
                    parts = ds_id.split(":", 2)
                    if len(parts) >= 3 and parts[1] in adapters:
                        needed_source_ids.add(parts[1])
                else:
                    state_src = (ds_states_existing.get(ds_id) or {}).get("source_id")
                    if state_src and state_src in adapters:
                        needed_source_ids.add(state_src)
                    else:
                        for aid, adp in adapters.items():
                            if isinstance(adp, RemoteBackupsAdapter):
                                needed_source_ids.add(aid)

            snapshot_cap = max(1, alert_monitor.coerce_int(
                (alerting_config.get("schedule_learning") or {}).get(
                    "snapshot_retention_count",
                )
            ) or alert_monitor.MAX_CURRENT_SNAPSHOT_DETAILS)

            pbs_adapters_by_id: dict[str, PbsAdapter] = {}
            for source_id in needed_source_ids:
                adapter = adapters.get(source_id)
                if adapter is None:
                    continue
                try:
                    source_datastores = adapter.fetch_datastores()
                except (requests.RequestException, RuntimeError, SourceConnectionError) as e:
                    source_errors[source_id] = str(e)
                    continue
                if isinstance(adapter, PbsAdapter):
                    pbs_adapters_by_id[source_id] = adapter

                for detail in source_datastores:
                    ds_id = detail.get("id", "")
                    if ds_id not in needed_ds_ids:
                        continue
                    backup_inventory = None
                    if detail.get("metrics"):
                        try:
                            backup_inventory = adapter.fetch_backup_inventory(
                                ds_id, snapshot_cap=snapshot_cap,
                            )
                        except (requests.RequestException, RuntimeError, SourceConnectionError) as e:
                            source_errors[source_id] = str(e)
                    alert_monitor.check_datastore(
                        detail,
                        alerting_config,
                        alerting_state,
                        backup_inventory=backup_inventory,
                        group_rules=group_rules,
                        persist_group_rules=False,
                        evaluate_schedules=False,
                    )
                    if ds_id and backup_inventory is not None:
                        fetched_datastore_ids.add(ds_id)
                        ds_ref = (alerting_state.get("datastores") or {}).get(ds_id)
                        if isinstance(ds_ref, dict) and ds_ref.get("vanished_at"):
                            ds_ref["vanished_at"] = None

            if pbs_adapters_by_id:
                pbs_sync_runtime = alert_monitor._collect_pbs_sync_runtime(
                    sync_links_cfg, pbs_adapters_by_id,
                )
        else:
            fetched_datastore_ids = set((alerting_state.get("datastores") or {}).keys())
    else:
        fetched_datastore_ids = set((alerting_state.get("datastores") or {}).keys())

    sync_alerts, sync_link_states = _eval_sl(
        sync_links_cfg, alerting_state, alerting_config,
        fetched_datastore_ids=fetched_datastore_ids,
        pbs_sync_runtime=pbs_sync_runtime,
    )

    ds_states = alerting_state.get("datastores") or {}
    ack_map = (alerting_state or {}).get("acknowledged_alerts") or {}
    links_payload = []
    for link in sync_links_cfg:
        link_id = link.get("id")
        if not link_id:
            continue
        link_state = sync_link_states.get(link_id) or {}
        summary = _alerting_ui._link_summary(link, link_state)
        summary["source_last_inventory_at"] = (
            ds_states.get(link.get("source_datastore_id")) or {}
        ).get("last_inventory_at")
        summary["target_last_inventory_at"] = (
            ds_states.get(link.get("target_datastore_id")) or {}
        ).get("last_inventory_at")
        summary["evaluated_at"] = link_state.get("evaluated_at")
        summary["effective_timezone"] = str(
            _tzinfo_for((link.get("schedule") or {}).get("timezone"), alerting_config)
        )
        summary["groups"] = [
            _alerting_ui._group_sync_entry(link, link_state, group_record)
            for group_record in (link_state.get("groups") or {}).values()
        ]
        links_payload.append(summary)

    alerts_payload = [
        _alerting_ui._serialize_alert(alert, ack_map) for alert in sync_alerts
    ]
    return jsonify({
        "mode": "live" if live else "cached",
        "source_errors": source_errors,
        "links": links_payload,
        "alerts": alerts_payload,
    })


@app.route("/api/alerting/test/dry-run", methods=["POST"])
@require_auth
@require_csrf
@limiter.limit("10 per minute")
def alerting_test_dry_run():
    """Simulate a full alerting run and return what would be sent — without sending."""
    alerting_config, error_response = _load_visual_alerting_config_or_500()
    if error_response is not None:
        return error_response
    alerting_state, _ = load_visual_alerting_state()
    group_rules, _ = load_visual_group_rules()
    adapters, _ = _build_adapters(alerting_config)
    if not adapters:
        return jsonify({"error": "No sources configured."}), 502

    datastores_with_source: list = []
    last_error: str | None = None
    for adapter in adapters.values():
        try:
            source_datastores = adapter.fetch_datastores()
        except (requests.RequestException, RuntimeError, SourceConnectionError) as e:
            last_error = str(e)
            continue
        for ds in source_datastores:
            datastores_with_source.append((ds, adapter))

    if not datastores_with_source and last_error is not None:
        return jsonify({"error": f"API unreachable: {last_error}"}), 502

    snapshot_cap = max(1, alert_monitor.coerce_int(
        (alerting_config.get("schedule_learning") or {}).get("snapshot_retention_count")
    ) or alert_monitor.MAX_CURRENT_SNAPSHOT_DETAILS)

    quiet = alert_monitor.is_quiet_hours(alerting_config)

    def _simulate_dispatch(alert_title, alert_priority, alert_key):
        """Match the daemon's suppression chain (quiet hours, cooldown)."""
        if quiet and alert_priority < alerting_config["quiet_hours"].get("min_priority", 4):
            return False, "quiet_hours"
        if not alert_monitor.should_alert(alerting_config, alerting_state, alert_key):
            return False, "cooldown"
        return True, None

    # ── Pass 1: fetch inventories and collect non-schedule alerts ────────
    pass1_entries: list = []  # list of {detail, result_index, alerts, name}
    fetched_datastore_ids: set = set()
    for detail, adapter in datastores_with_source:
        ds_id = detail.get("id", "")
        if ds_id:
            fetched_datastore_ids.add(ds_id)

        backup_inventory = None
        inventory_error = None
        if detail.get("metrics"):
            try:
                backup_inventory = adapter.fetch_backup_inventory(
                    ds_id, snapshot_cap=snapshot_cap,
                )
            except (requests.RequestException, RuntimeError, SourceConnectionError) as inv_err:
                inventory_error = str(inv_err)

        alerts, backup_status = alert_monitor.check_datastore(
            detail, alerting_config, alerting_state,
            backup_inventory=backup_inventory,
            group_rules=group_rules,
            persist_group_rules=False,
            evaluate_schedules=False,
        )
        pass1_entries.append({
            "detail": detail,
            "ds_id": ds_id,
            "backup_status": backup_status,
            "inventory_error": inventory_error,
            "alerts": list(alerts),
        })

    # ── Pass 2: deferred schedule eval + sync-link engine ────────────────
    managed = _collect_managed_target_groups(alerting_config, alerting_state)
    tzinfo = alert_monitor.get_schedule_timezone(alerting_config)
    for entry in pass1_entries:
        detail = entry["detail"]
        ds_state = (alerting_state.get("datastores") or {}).get(entry["ds_id"], {})
        pending = ds_state.pop("_pending_schedule_eval", None)
        if not pending:
            continue
        for group_key in pending.get("group_keys") or []:
            if (entry["ds_id"], group_key) in managed:
                continue
            group_state = (ds_state.get("backup_groups") or {}).get(group_key)
            if not isinstance(group_state, dict):
                continue
            effective_model = group_state.get("schedule_model")
            if not isinstance(effective_model, dict):
                continue
            entry["alerts"].extend(alert_monitor.evaluate_missed_backup_alerts(
                detail, group_state, effective_model, alerting_config, tzinfo,
            ))

    sync_alerts: list = []
    if (alerting_config.get("sync_links") or []):
        from alerting.sync_links import evaluate_sync_links as _eval_sl
        sync_alerts, _states = _eval_sl(
            alerting_config.get("sync_links") or [],
            alerting_state, alerting_config,
            fetched_datastore_ids=fetched_datastore_ids,
        )

    # Route each push alert to its target datastore entry; fall back to a
    # synthetic bucket if the target wasn't polled this run.
    entries_by_id: dict = {e["ds_id"]: e for e in pass1_entries}
    sync_bucket_alerts: list = []
    for alert in sync_alerts:
        ds_id = getattr(alert, "datastore_id", None)
        target = entries_by_id.get(ds_id)
        if target is None:
            sync_bucket_alerts.append(alert)
        else:
            target["alerts"].append(alert)

    results = []
    for entry in pass1_entries:
        serialized = []
        for alert in entry["alerts"]:
            would_send, suppressed_by = _simulate_dispatch(
                alert.title, alert.priority, alert.key,
            )
            serialized.append({
                "title": alert.title,
                "message": alert.message,
                "priority": alert.priority,
                "tags": alert.tags,
                "would_send": would_send,
                "suppressed_by": suppressed_by,
            })
        results.append({
            "datastore": entry["detail"].get("name", entry["ds_id"]),
            "backup_status": entry["backup_status"],
            "inventory_error": entry["inventory_error"],
            "alerts": serialized,
        })

    if sync_bucket_alerts:
        serialized = []
        for alert in sync_bucket_alerts:
            would_send, suppressed_by = _simulate_dispatch(
                alert.title, alert.priority, alert.key,
            )
            serialized.append({
                "title": alert.title,
                "message": alert.message,
                "priority": alert.priority,
                "tags": alert.tags,
                "would_send": would_send,
                "suppressed_by": suppressed_by,
            })
        results.append({
            "datastore": "<unpolled push target>",
            "backup_status": "inventory unavailable",
            "inventory_error": None,
            "alerts": serialized,
        })

    total_alerts = sum(len(r["alerts"]) for r in results)
    would_send_count = sum(1 for r in results for a in r["alerts"] if a["would_send"])
    return jsonify({
        "datastores_checked": len(results),
        "total_alerts": total_alerts,
        "would_send": would_send_count,
        "quiet_hours_active": quiet,
        "results": results,
    })


@app.route("/api/alerting/test/live", methods=["POST"])
@require_auth
@require_csrf
@limiter.limit("10 per minute")
def alerting_test_live():
    """Run a real alerting check and send notifications via ntfy."""
    guard = read_only_guard()
    if guard:
        return guard

    config = alert_monitor.load_config()
    state = alert_monitor.load_state()
    output = io.StringIO()
    try:
        with contextlib.redirect_stdout(output):
            alert_monitor.run_check(config, state)
        _audit("test_live")
        out = output.getvalue()
        return jsonify({"ok": True, "output": out[-8192:] if len(out) > 8192 else out})
    except Exception as e:  # noqa: BLE001 — API boundary: coerce any error into JSON 500
        out = output.getvalue()
        return jsonify({"ok": False, "error": str(e), "output": out[-8192:] if len(out) > 8192 else out}), 500


@app.route("/api/alerting/test/notify", methods=["POST"])
@require_auth
@require_csrf
@limiter.limit("10 per minute")
def alerting_test_notify():
    """Send a single test notification to verify the ntfy configuration."""
    guard = read_only_guard()
    if guard:
        return guard

    body = request.get_json(silent=True) or {}
    severity = body.get("severity", "warning")
    if severity not in ("warning", "critical"):
        severity = "warning"

    config = alert_monitor.load_config()
    ntfy_url = config.get("ntfy_url", "").rstrip("/")
    ntfy_topic = config.get("ntfy_topic", "")
    ntfy_token = NTFY_TOKEN or config.get("ntfy_token", "")

    if not ntfy_url or not ntfy_topic:
        return jsonify({"ok": False, "error": "ntfy_url and ntfy_topic must be configured."}), 400

    try:
        _validate_ntfy_url(ntfy_url)
    except ValueError as exc:
        return jsonify({"ok": False, "error": str(exc)}), 400

    prio_cfg = config.get("notification_priorities", {})
    default_prio = 4 if severity == "warning" else 5
    priority = max(1, min(5, int(prio_cfg.get(severity) or default_prio)))

    url = f"{ntfy_url}/{quote(ntfy_topic, safe='')}"
    severity_label = severity.capitalize()
    tag = "warning" if severity == "warning" else "rotating_light"
    headers = {
        "Title": alert_monitor._ntfy_header_safe(f"PBS Monitor - Test Notification ({severity_label})"),
        "Priority": str(priority),
        "Tags": alert_monitor._ntfy_header_safe(tag),
    }
    if ntfy_token:
        headers["Authorization"] = f"Bearer {ntfy_token}"

    try:
        resp = requests.post(
            url,
            data=f"Test {severity_label} notification from PBS Monitor (ntfy priority {priority}).".encode(),
            headers=headers,
            timeout=10,
        )
        resp.raise_for_status()
        alert_monitor.append_notification_log(ALERTING_LOG_PATH, {
            "timestamp": datetime.now(UTC).isoformat(),
            "source": "webui-test",
            "title": f"PBS Monitor - Test Notification ({severity_label})",
            "message": f"Test {severity_label} notification from PBS Monitor (ntfy priority {priority}).",
            "priority": priority,
            "datastore_name": None,
            "alert_key": None,
        })
        _audit("test_notify", severity=severity)
        return jsonify({"ok": True, "url": url, "priority": priority})
    except requests.RequestException as e:
        status_code = getattr(getattr(e, "response", None), "status_code", None)
        return jsonify({"ok": False, "error": str(e), "status_code": status_code}), 502


# ── Per-source connection test ────────────────────────────────────────────────

_TEST_STEP_NAMES = ("settings", "reachable", "auth", "datastores")


def _classify_health_for_test(health):
    """Map a HealthResult to the "reachable" step dict.

    Returns ``(step_dict, keep_going)``. When *keep_going* is False the caller
    stops and finalises after this step. PBS reports 401/403 as ``degraded``;
    we treat that as reachable-ok so the auth step owns the error message.
    """
    status = health.status
    if status == "ok":
        return (
            {"name": "reachable", "status": "ok",
             "message": health.message or "API reachable"},
            True,
        )
    if status == "degraded":
        msg = health.message or ""
        if "401" in msg or "403" in msg or "auth" in msg.lower():
            return (
                {"name": "reachable", "status": "ok",
                 "message": "API reachable (auth check pending)"},
                True,
            )
        return (
            {"name": "reachable", "status": "warn",
             "message": msg or "API degraded"},
            True,
        )
    # status == "down"
    if health.net_issue:
        return (
            {"name": "reachable", "status": "fail", "message": health.net_issue},
            False,
        )
    return (
        {"name": "reachable", "status": "fail",
         "message": f"API unreachable: {health.message or 'unknown error'}"},
        False,
    )


def _auth_error_message(stype, code):
    """Translate 401/403 responses into a user-facing step message."""
    if stype == "pbs":
        if code == 401:
            return "Authentication failed (HTTP 401) — token value may be wrong"
        if code == 403:
            return (
                "Token lacks required permissions "
                "(Datastore.Audit + Sys.Audit on '/')"
            )
    else:
        if code == 401:
            return "Authentication failed (HTTP 401) — Bearer token invalid"
        if code == 403:
            return "Token present but lacks read access to monitoring API"
    return f"HTTP {code} from source API"


def _summarize_backup_coverage(adapter, datastores, stype):
    """Return ``(total_snapshots, has_any)`` across the given datastores.

    Both adapters populate ``metrics.backup_count`` in ``fetch_datastores``
    with the real per-store snapshot total (remote_backups: documented
    required field; PBS: summed in ``_count_backups``), so summing is the
    primary path. For ``remote_backups`` with the metric unexpectedly
    missing on every store we probe the first store with a cheap
    ``fetch_backup_inventory(snapshot_cap=1)`` call to still report
    presence accurately.
    """
    total = 0
    for d in datastores:
        total += int((d.get("metrics") or {}).get("backup_count") or 0)
    if total > 0:
        return total, True
    if stype != "remote_backups" or not datastores:
        return 0, False

    first = datastores[0]
    ds_id = first.get("id")
    if not ds_id:
        return 0, False
    try:
        inventory = adapter.fetch_backup_inventory(ds_id, snapshot_cap=1)
    except (requests.RequestException, RuntimeError, SourceConnectionError):
        return 0, False
    summary = (inventory or {}).get("summary") or {}
    probe_count = int(summary.get("snapshot_count") or 0)
    return probe_count, probe_count > 0


def _finalize_test_result(steps, source_id):
    """Compute ok/summary from the collected steps and pad missing ones."""
    first_fail = next((s["name"] for s in steps if s["status"] == "fail"), None)
    present = {s["name"] for s in steps}
    for name in _TEST_STEP_NAMES:
        if name not in present:
            steps.append({"name": name, "status": "skipped", "message": ""})
    order = {n: i for i, n in enumerate(_TEST_STEP_NAMES)}
    steps.sort(key=lambda s: order.get(s["name"], 999))

    if first_fail is not None:
        return {
            "ok": False,
            "source_id": source_id,
            "steps": steps,
            "summary": f"Failed at step: {first_fail}",
        }
    has_warn = any(s["status"] == "warn" for s in steps)
    return {
        "ok": True,
        "source_id": source_id,
        "steps": steps,
        "summary": "Connection successful with warnings" if has_warn
                   else "Connection successful",
    }


@app.route("/api/alerting/test/source", methods=["POST"])
@require_auth
@require_csrf
@limiter.limit("10 per minute")
def alerting_test_source():
    """Run a step-by-step connection probe for a single source entry.

    The body carries one *source* object (same shape the sources list uses in
    config.json). The entry is validated and used in-memory — the saved
    config.json is not consulted. Env vars are read from the process
    environment. The endpoint never mutates state and is allowed in
    read-only mode.
    """
    body = request.get_json(silent=True) or {}
    entry = body.get("source")
    if not isinstance(entry, dict):
        return jsonify({"error": "Request body must contain a 'source' object."}), 400

    source_id = entry.get("id") or "?"
    steps: list = []

    # Step 1 — settings
    try:
        validated = _validators._validate_sources_payload(
            [entry], legacy_api_base=None,
        )
    except ValueError as exc:
        msg = str(exc)
        if msg.startswith("sources[0]."):
            msg = msg[len("sources[0]."):]
        elif msg.startswith("sources[0]"):
            msg = msg[len("sources[0]"):].lstrip(":. ")
        steps.append({"name": "settings", "status": "fail", "message": msg})
        return jsonify(_finalize_test_result(steps, source_id))

    validated_entry = validated[0]
    source_id = validated_entry["id"]
    stype = validated_entry["type"]
    env_name = (
        validated_entry.get("api_key_env", "API_KEY")
        if stype == "remote_backups"
        else validated_entry["token_env"]
    )
    if not os.environ.get(env_name, ""):
        steps.append({
            "name": "settings", "status": "fail",
            "message": f"Environment variable {env_name} is not set",
        })
        return jsonify(_finalize_test_result(steps, source_id))

    steps.append({
        "name": "settings", "status": "ok",
        "message": "All required fields present",
    })

    # Step 2 — reachable
    try:
        adapter = build_source(validated_entry)
    except (ValueError, RuntimeError) as exc:
        steps.append({"name": "reachable", "status": "fail", "message": str(exc)})
        return jsonify(_finalize_test_result(steps, source_id))

    try:
        health = adapter.check_health()
    except Exception as exc:  # noqa: BLE001 — API boundary: never crash the handler
        steps.append({"name": "reachable", "status": "fail", "message": str(exc)})
        return jsonify(_finalize_test_result(steps, source_id))

    reach_step, keep_going = _classify_health_for_test(health)
    steps.append(reach_step)
    if not keep_going:
        return jsonify(_finalize_test_result(steps, source_id))

    # Step 3 (auth) and Step 4 (datastores) share one fetch call.
    try:
        datastores = adapter.fetch_datastores()
    except requests.HTTPError as exc:
        code = exc.response.status_code if exc.response is not None else 0
        steps.append({
            "name": "auth", "status": "fail",
            "message": _auth_error_message(stype, code),
        })
        return jsonify(_finalize_test_result(steps, source_id))
    except RuntimeError as exc:
        steps.append({"name": "auth", "status": "fail", "message": str(exc)})
        return jsonify(_finalize_test_result(steps, source_id))
    except (SourceConnectionError, requests.RequestException) as exc:
        steps.append({"name": "auth", "status": "fail", "message": str(exc)})
        return jsonify(_finalize_test_result(steps, source_id))

    steps.append({
        "name": "auth", "status": "ok", "message": "Authentication succeeded",
    })

    if not datastores:
        steps.append({
            "name": "datastores", "status": "warn",
            "message": "No datastores accessible with this token",
        })
        return jsonify(_finalize_test_result(steps, source_id))

    try:
        total_snapshots, has_any = _summarize_backup_coverage(adapter, datastores, stype)
    except Exception:  # noqa: BLE001 — never fail the probe on a bookkeeping error
        total_snapshots, has_any = 0, False

    total = len(datastores)
    noun = "datastore" if total == 1 else "datastores"
    if not has_any:
        steps.append({
            "name": "datastores", "status": "warn",
            "message": f"Found {total} {noun} but no backups yet",
        })
    elif total_snapshots > 0:
        snap_noun = "snapshot" if total_snapshots == 1 else "snapshots"
        steps.append({
            "name": "datastores", "status": "ok",
            "message": f"Found {total} {noun}, {total_snapshots} {snap_noun} total",
        })
    else:
        steps.append({
            "name": "datastores", "status": "ok",
            "message": f"Found {total} {noun}, backups present",
        })

    return jsonify(_finalize_test_result(steps, source_id))


@app.route("/api/alerting/notification-log", methods=["GET"])
@require_auth
def get_notification_log():
    """Return the notification history log."""
    try:
        if ALERTING_LOG_PATH.exists():
            with open(ALERTING_LOG_PATH) as f:
                entries = json.load(f)
        else:
            entries = []
        return jsonify({"entries": entries, "count": len(entries)})
    except Exception as e:  # noqa: BLE001 — API boundary: coerce any error into JSON 500
        return jsonify({"ok": False, "error": str(e)}), 500


@app.route("/api/alerting/notification-log", methods=["DELETE"])
@require_auth
@require_csrf
@limiter.limit("30 per minute")
def clear_notification_log():
    """Clear the notification history log."""
    guard = read_only_guard()
    if guard:
        return guard
    try:
        _write_json_atomic(ALERTING_LOG_PATH, [])
        _audit("notification_log_clear")
        return jsonify({"ok": True})
    except Exception as e:  # noqa: BLE001 — API boundary: coerce any error into JSON 500
        return jsonify({"ok": False, "error": str(e)}), 500


@app.route("/api/alerting/notification-log/entry", methods=["DELETE"])
@require_auth
@require_csrf
@limiter.limit("60 per minute")
def delete_notification_log_entry():
    """Delete a single entry from the notification log by timestamp."""
    guard = read_only_guard()
    if guard:
        return guard
    data = request.get_json(silent=True) or {}
    timestamp = data.get("timestamp")
    if not timestamp or not isinstance(timestamp, str) or len(timestamp) > 64:
        return jsonify({"ok": False, "error": "timestamp required"}), 400
    try:
        entries = []
        if ALERTING_LOG_PATH.exists():
            with open(ALERTING_LOG_PATH) as f:
                entries = json.load(f)
        new_entries = [e for e in entries if e.get("timestamp") != timestamp]
        if len(new_entries) == len(entries):
            return jsonify({"ok": False, "error": "Entry not found"}), 404
        _write_json_atomic(ALERTING_LOG_PATH, new_entries)
        _audit("notification_log_delete_entry")
        return jsonify({"ok": True, "remaining": len(new_entries)})
    except Exception as e:  # noqa: BLE001 — API boundary: coerce any error into JSON 500
        return jsonify({"ok": False, "error": str(e)}), 500


@app.route("/api/health")
@require_auth
def get_health():
    """Aggregate per-source health checks.

    Keeps the pre-phase-8 top-level ``{status, message}`` shape (populated from
    the first remote_backups source, if any) and adds a ``sources`` list with
    one entry per configured adapter so the dashboard can render multi-source
    status without breaking older clients.
    """
    alerting_config, error_response = _load_visual_alerting_config_or_500()
    if error_response is not None:
        return error_response
    adapters, _ = _build_adapters(alerting_config)

    sources_health: list = []
    overall = "ok"
    first_rb: dict | None = None
    for source_id, adapter in adapters.items():
        src_type, _ = _source_meta(alerting_config, source_id)
        try:
            health = adapter.check_health()
        except Exception as e:  # noqa: BLE001 — adapter-level fallback
            entry = {
                "source_id": source_id,
                "source_type": src_type or "remote_backups",
                "status": "down",
                "message": str(e),
            }
        else:
            entry = {
                "source_id": source_id,
                "source_type": src_type or "remote_backups",
                "status": health.status,
                "message": health.message or "",
            }
        sources_health.append(entry)
        if entry["status"] == "down":
            overall = "down"
        elif entry["status"] == "degraded" and overall != "down":
            overall = "degraded"
        if first_rb is None and isinstance(adapter, RemoteBackupsAdapter):
            first_rb = entry

    top = first_rb or (sources_health[0] if sources_health else None)
    if top is None:
        return jsonify({"status": "unknown", "message": "No sources configured.", "sources": [], "overall": "unknown"})
    return jsonify({
        "status": top["status"],
        "message": top["message"],
        "sources": sources_health,
        "overall": overall,
    })


@app.route("/api/datastores/<datastore_id>/backups")
@require_auth
def get_datastore_backups(datastore_id):
    """Fetch namespace-aware backup browsing data for a single datastore."""
    alerting_config, error_response = _load_visual_alerting_config_or_500()
    if error_response is not None:
        return error_response
    adapters, _ = _build_adapters(alerting_config)
    adapter = _adapter_for_datastore(adapters, datastore_id)
    if adapter is None:
        return jsonify({"error": "No matching source for this datastore."}), 404

    if isinstance(adapter, PbsAdapter):
        snapshot_cap = max(1, alert_monitor.coerce_int(
            (alerting_config.get("schedule_learning") or {}).get("snapshot_retention_count")
        ) or alert_monitor.MAX_CURRENT_SNAPSHOT_DETAILS)
        try:
            inventory = adapter.fetch_backup_inventory(
                datastore_id, snapshot_cap=snapshot_cap,
            )
        except (requests.RequestException, RuntimeError, SourceConnectionError) as e:
            return jsonify({"error": f"Backup browsing unavailable: {e}"}), 502

        # PBS has no backup-protocol concept, so `protocols` stays empty.
        namespaces = _normalise_pbs_browser_namespaces(inventory)
        return jsonify({
            "datastore_id": datastore_id,
            "summary": inventory.get("summary") or {
                "namespace_count": len(namespaces),
                "group_count": sum(ns.get("group_count", 0) for ns in namespaces),
                "snapshot_count": sum(ns.get("snapshot_count", 0) for ns in namespaces),
            },
            "namespaces": namespaces,
            "protocols": {},
        })

    # RemoteBackupsAdapter branch — preserve the pre-phase-8 response shape
    # (overview + per-namespace + per-protocol detail requests).
    base_path = f"/monitoring/v1/datastores/{datastore_id}/backups"
    try:
        overview = adapter._api_get(base_path)
    except (requests.RequestException, RuntimeError, SourceConnectionError) as e:
        return jsonify({"error": f"Backup browsing unavailable: {e}"}), 502

    namespace_entries = overview.get("namespaces") or [{"ns": "", "comment": None}]
    namespace_entries = sorted(
        namespace_entries,
        key=lambda item: (item.get("ns", "") != "", item.get("ns", "")),
    )

    namespaces = []
    for namespace_meta in namespace_entries:
        namespace_value = namespace_meta.get("ns", "")
        try:
            namespace_data = adapter._api_get(base_path, params={"ns": namespace_value})
        except (requests.RequestException, RuntimeError, SourceConnectionError) as e:
            namespaces.append({
                "ns": namespace_value,
                "label": namespace_value or "root",
                "comment": namespace_meta.get("comment"),
                "group_count": 0,
                "snapshot_count": 0,
                "groups": [],
                "error": str(e),
            })
            continue

        namespaces.append(normalize_namespace(namespace_meta, namespace_data))

    protocols = {}
    protocol_paths = {
        "rsync": f"/monitoring/v1/datastores/{datastore_id}/backups/rsync",
        "sftp": f"/monitoring/v1/datastores/{datastore_id}/backups/sftp",
        "zfs_recv": f"/monitoring/v1/datastores/{datastore_id}/backups/zfs-recv",
    }
    for protocol_name, protocol_path in protocol_paths.items():
        try:
            payload = adapter._api_get(protocol_path)
        except (requests.RequestException, RuntimeError, SourceConnectionError):
            continue

        if protocol_name == "zfs_recv" and should_hide_zfs_recv(payload):
            continue

        if isinstance(payload, list) and payload or isinstance(payload, dict) and payload:
            protocols[protocol_name] = payload

    return jsonify({
        "datastore_id": datastore_id,
        "summary": {
            "namespace_count": len(namespaces),
            "group_count": sum(namespace.get("group_count", 0) for namespace in namespaces),
            "snapshot_count": sum(namespace.get("snapshot_count", 0) for namespace in namespaces),
        },
        "namespaces": namespaces,
        "protocols": protocols,
    })


@app.route("/api/datastores/<datastore_id>/storage-history")
@require_auth
def get_storage_history(datastore_id):
    """Return the persisted storage-usage time series for one datastore.

    The alerting daemon writes raw samples on every poll and downsamples older
    data into hourly/6-hourly/daily tiers.  This endpoint reads straight from
    state.json — no upstream API call — so the response is empty until the
    daemon has run at least once.
    """
    range_str = request.args.get("range", "30d")
    from_raw = request.args.get("from")
    to_raw = request.args.get("to")

    use_window = from_raw is not None or to_raw is not None
    window_from = None
    window_to = None
    if use_window:
        if from_raw is None or to_raw is None:
            return jsonify({"error": "Both 'from' and 'to' are required when either is set."}), 400
        try:
            window_from = int(from_raw)
            window_to = int(to_raw)
        except (TypeError, ValueError):
            return jsonify({"error": "'from' and 'to' must be integer unix timestamps."}), 400
        if window_from <= 0 or window_to <= 0:
            return jsonify({"error": "'from' and 'to' must be positive integers."}), 400
        if window_from >= window_to:
            return jsonify({"error": "'from' must be strictly less than 'to'."}), 400
    elif range_str not in STORAGE_HISTORY_RANGE_ALLOWED:
        allowed = ", ".join(STORAGE_HISTORY_RANGE_ALLOWED)
        return jsonify({"error": f"Invalid range. Allowed: {allowed}."}), 400

    alerting_config = load_visual_alerting_config()
    alerting_state, state_source = load_visual_alerting_state()
    ds_state = alerting_state.get("datastores", {}).get(datastore_id) or {}
    history = ds_state.get("storage_history") or {}

    if use_window:
        tiers = STORAGE_HISTORY_ALL_TIERS
        cutoff_ts = None
    else:
        tiers = STORAGE_HISTORY_RANGE_TIERS.get(range_str, ("raw", "hourly"))
        cutoff_seconds = _storage_history_range_seconds(range_str)
        cutoff_ts = None
        if cutoff_seconds is not None:
            cutoff_ts = int(datetime.now(UTC).timestamp()) - cutoff_seconds

    deduped = {}
    for tier in tiers:
        entries = history.get(tier) or []
        for point in entries:
            if not isinstance(point, dict):
                continue
            ts = point.get("ts")
            if not isinstance(ts, int):
                continue
            if use_window:
                assert window_from is not None and window_to is not None
                if ts < window_from or ts > window_to:
                    continue
            elif cutoff_ts is not None and ts < cutoff_ts:
                continue
            deduped[ts] = {
                "ts": ts,
                "used_bytes": point.get("used_bytes"),
                "available_bytes": point.get("available_bytes"),
                "used_percent": point.get("used_percent"),
                "sample_source": point.get("source") or "polled",
            }
    ordered = sorted(deduped.values(), key=lambda p: p["ts"])

    thresholds = alerting_config.get("thresholds") or {}
    backfill_status = history.get("backfill_rrd_status")
    payload = {
        "datastore_id": datastore_id,
        "range": None if use_window else range_str,
        "tiers": list(tiers),
        "points": ordered,
        "sample_count": len(ordered),
        "oldest_ts": ordered[0]["ts"] if ordered else None,
        "newest_ts": ordered[-1]["ts"] if ordered else None,
        "source": "daemon" if ordered else "empty",
        "state_source": state_source,
        "backfill_status": backfill_status if isinstance(backfill_status, dict) else None,
        "thresholds": {
            "storage_warn_percent": thresholds.get("storage_warn_percent"),
            "storage_crit_percent": thresholds.get("storage_crit_percent"),
        },
    }
    if use_window:
        payload["from"] = window_from
        payload["to"] = window_to
    return jsonify(payload)


def _parse_bool_query(raw_val, default=False):
    if raw_val is None or raw_val == "":
        return default
    lowered = str(raw_val).strip().lower()
    if lowered in ("1", "true", "yes"):
        return True
    if lowered in ("0", "false", "no"):
        return False
    return None


@app.route("/api/datastores/<datastore_id>/storage-history/forecast")
@require_auth
def get_storage_history_forecast(datastore_id):
    """Compute a linear storage-usage forecast over a selectable basis window.

    Reads locally persisted multi-tier storage history from state.json (no
    upstream API call). Optionally simulates future stepped autoscaling when
    live autoscaling parameters are supplied by the dashboard.
    """
    fit_from_raw = request.args.get("fit_from")
    fit_to_raw = request.args.get("fit_to")
    horizon_raw = request.args.get("horizon_days", "30")

    fit_from = None
    fit_to = None
    if fit_from_raw is not None or fit_to_raw is not None:
        if fit_from_raw is None or fit_to_raw is None:
            return jsonify({"error": "Both 'fit_from' and 'fit_to' are required when either is set."}), 400
        try:
            fit_from = int(fit_from_raw)
            fit_to = int(fit_to_raw)
        except (TypeError, ValueError):
            return jsonify({"error": "'fit_from' and 'fit_to' must be integer unix timestamps."}), 400
        if fit_from <= 0 or fit_to <= 0:
            return jsonify({"error": "'fit_from' and 'fit_to' must be positive integers."}), 400
        if fit_from >= fit_to:
            return jsonify({"error": "'fit_from' must be strictly less than 'fit_to'."}), 400

    try:
        horizon_days = int(horizon_raw)
    except (TypeError, ValueError):
        return jsonify({"error": "'horizon_days' must be an integer."}), 400
    if not (
        _storage_analytics.FORECAST_MIN_HORIZON_DAYS
        <= horizon_days
        <= _storage_analytics.FORECAST_MAX_HORIZON_DAYS
    ):
        return jsonify({
            "error": (
                f"'horizon_days' must be between "
                f"{_storage_analytics.FORECAST_MIN_HORIZON_DAYS} and "
                f"{_storage_analytics.FORECAST_MAX_HORIZON_DAYS}."
            )
        }), 400

    def _parse_opt_float(name, lo=None, hi=None):
        raw = request.args.get(name)
        if raw is None or raw == "":
            return None, None
        try:
            val = float(raw)
        except (TypeError, ValueError):
            return None, f"'{name}' must be a number."
        if not math.isfinite(val):
            return None, f"'{name}' must be a finite number."
        if lo is not None and val < lo:
            return None, f"'{name}' must be >= {lo}."
        if hi is not None and val > hi:
            return None, f"'{name}' must be <= {hi}."
        return val, None

    size_gb, err = _parse_opt_float("size_gb", lo=0.0)
    if err:
        return jsonify({"error": err}), 400
    total_bytes, err = _parse_opt_float("total_bytes", lo=0.0)
    if err:
        return jsonify({"error": err}), 400

    autoscale_enabled = _parse_bool_query(request.args.get("autoscale_enabled"), default=False)
    if autoscale_enabled is None:
        return jsonify({"error": "'autoscale_enabled' must be a boolean."}), 400
    autoscale_up_only = _parse_bool_query(request.args.get("autoscale_up_only"), default=False)
    if autoscale_up_only is None:
        return jsonify({"error": "'autoscale_up_only' must be a boolean."}), 400

    autoscale_lower, err = _parse_opt_float("autoscale_lower", lo=0.0, hi=99.0)
    if err:
        return jsonify({"error": err}), 400
    autoscale_upper, err = _parse_opt_float("autoscale_upper", lo=1.0, hi=100.0)
    if err:
        return jsonify({"error": err}), 400

    autoscaling_cfg = None
    if autoscale_enabled and autoscale_upper is not None:
        autoscaling_cfg = {
            "enabled": True,
            "scale_up_only": autoscale_up_only,
            "lower_threshold_percent": autoscale_lower or 0.0,
            "upper_threshold_percent": autoscale_upper,
        }

    alerting_config = load_visual_alerting_config()
    alerting_state, state_source = load_visual_alerting_state()
    ds_state = alerting_state.get("datastores", {}).get(datastore_id) or {}
    history = ds_state.get("storage_history") or {}
    thresholds = alerting_config.get("thresholds") or {}

    forecast = _storage_analytics.compute_storage_forecast(
        history,
        fit_from=fit_from,
        fit_to=fit_to,
        horizon_days=horizon_days,
        current_total_bytes=total_bytes,
        current_size_gb=size_gb,
        autoscaling=autoscaling_cfg,
        warn_percent=thresholds.get("storage_warn_percent"),
        crit_percent=thresholds.get("storage_crit_percent"),
    )
    forecast["datastore_id"] = datastore_id
    forecast["state_source"] = state_source
    return jsonify(forecast)


@app.route(
    "/api/datastores/<datastore_id>/storage-history/backfill",
    methods=["POST"],
)
@require_auth
@require_csrf
@limiter.limit("10 per minute")
def trigger_storage_backfill(datastore_id):
    """Flag a PBS datastore so the next monitor cycle re-runs the RRD backfill.

    Non-destructive: only sets ``storage_history.backfill_rrd_status.status =
    "pending_retry"`` so that the daemon's PBS backfill hook picks it up on
    its next poll.  No RRD fetches happen in-process to avoid duplicating the
    PBS adapter's TLS/session management inside the WebUI.
    """
    guard = read_only_guard()
    if guard:
        return guard
    if not isinstance(datastore_id, str) or not datastore_id.startswith("pbs:"):
        return jsonify({
            "ok": False,
            "error": "Backfill is only available for PBS datastores.",
        }), 400

    state = _load_alerting_state_for_write()
    datastores = state.setdefault("datastores", {})
    ds_state = datastores.setdefault(
        datastore_id, alert_monitor.default_datastore_state(datastore_id),
    )
    storage_history = ds_state.setdefault(
        "storage_history", alert_monitor.default_storage_history(),
    )
    storage_history["backfill_rrd_status"] = {
        "status": "pending_retry",
        "requested_at": datetime.now(UTC).isoformat(),
    }
    _write_json_atomic(ALERTING_STATE_PATH, state)
    _audit("storage_backfill_scheduled", datastore_id=datastore_id)

    alerting_config = load_visual_alerting_config()
    interval_raw = alert_monitor.coerce_int(
        alerting_config.get("daemon_interval_seconds"),
    )
    interval = interval_raw if (interval_raw and interval_raw > 0) else 1800
    return jsonify({
        "ok": True,
        "status": "scheduled",
        "next_cycle_in_s": interval,
    }), 202


_status_feed_cache_webui = {"ts": 0.0, "data": None}


def _status_feed_params(config: dict) -> "tuple[str, int]":
    """Return (url, cache_ttl_seconds) from alerting config, with defaults."""
    sf = (config or {}).get("status_feed") or {}
    url = (sf.get("url") or "").strip() or _status_feed.DEFAULT_FEED_URL
    cm = sf.get("cache_minutes")
    try:
        ttl = int(cm) * 60 if cm is not None else 600
    except (TypeError, ValueError):
        ttl = 600
    if ttl < 0:
        ttl = 600
    return url, ttl


def _iso_or_none(dt):
    return dt.isoformat() if dt else None


def _feed_items_for_ui(feed: dict, max_items: int = 25) -> list[dict]:
    """Flatten the raw JSON feed into a UI-friendly list of items."""
    if not isinstance(feed, dict):
        return []
    _, id_to_name = _status_feed.index_resources(feed)
    now = datetime.now(UTC)
    items = []
    for entry in feed.get("included", []) or []:
        if entry.get("type") != "status_report":
            continue
        attrs = entry.get("attributes") or {}
        starts_at = _status_feed.parse_iso(attrs.get("starts_at"))
        ends_at = _status_feed.parse_iso(attrs.get("ends_at"))
        agg = (attrs.get("aggregate_state") or "").lower()
        is_ongoing = (
            agg != "resolved"
            and (ends_at is None or ends_at > now)
        )
        affected = attrs.get("affected_resources") or []
        affected_hosts = [
            id_to_name[str(a.get("status_page_resource_id") or "")]
            for a in affected
            if str(a.get("status_page_resource_id") or "") in id_to_name
        ]
        items.append({
            "id": entry.get("id"),
            "title": (attrs.get("title") or "").strip(),
            "report_type": (attrs.get("report_type") or "").strip(),
            "aggregate_state": agg,
            "starts_at": _iso_or_none(starts_at),
            "ends_at": _iso_or_none(ends_at),
            "is_ongoing": is_ongoing,
            "affected_hosts": affected_hosts,
            "_sort": (0 if is_ongoing else 1, -(starts_at.timestamp() if starts_at else 0.0)),
        })
    items.sort(key=lambda x: x["_sort"])
    for it in items:
        it.pop("_sort", None)
    return items[:max_items]


@app.route("/api/status/feed")
@require_auth
def get_status_feed():
    """Proxy for the remote-backups.com status JSON feed.

    Cached server-side; ``?refresh=1`` forces a fresh fetch and replaces
    the cache.  Response shape is normalized for direct consumption by the
    dashboard modal (see ``_feed_items_for_ui``).
    """
    force_refresh = request.args.get("refresh", "").lower() in ("1", "true", "yes")
    config = alert_monitor.load_config()
    url, cache_ttl = _status_feed_params(config)

    feed = _status_feed.fetch_status_feed(
        url,
        cache=_status_feed_cache_webui,
        cache_ttl_seconds=cache_ttl,
        force_refresh=force_refresh,
    )
    if feed is None:
        return jsonify({"error": "Failed to fetch status feed."}), 502

    cached = not force_refresh and (
        time.monotonic() - _status_feed_cache_webui.get("ts", 0.0)
    ) < cache_ttl and _status_feed_cache_webui.get("data") is feed

    attrs = (feed.get("data") or {}).get("attributes") or {}
    payload = {
        "aggregate_state": (attrs.get("aggregate_state") or "").lower(),
        "updated_at": attrs.get("updated_at"),
        "items": _feed_items_for_ui(feed),
        "fetched_at": time.time(),
        "cached": cached,
    }
    return jsonify(payload)


@app.route("/api/status/summary")
@require_auth
def get_status_summary():
    """Compact status summary used by the dashboard banner.

    Returns ``aggregate_state``, whether any currently-open incident affects
    a configured host (``has_relevant_incident``), and up to three relevant
    incident records.
    """
    config = alert_monitor.load_config()
    url, cache_ttl = _status_feed_params(config)
    feed = _status_feed.fetch_status_feed(
        url,
        cache=_status_feed_cache_webui,
        cache_ttl_seconds=cache_ttl,
    )
    if feed is None:
        return jsonify({
            "aggregate_state": "unknown",
            "has_relevant_incident": False,
            "relevant_incidents": [],
            "configured_hosts": [],
            "error": "Failed to fetch status feed.",
        }), 200

    attrs = (feed.get("data") or {}).get("attributes") or {}
    aggregate_state = (attrs.get("aggregate_state") or "").lower()

    sf = config.get("status_feed") or {}
    overrides = config.get("host_overrides") or []
    default_host = (sf.get("default_host") or "").strip()
    hosts = []
    seen = set()
    for h in [default_host] + [
        (e.get("host") or "").strip() for e in overrides if isinstance(e, dict)
    ]:
        if h and h.lower() not in seen:
            hosts.append(h)
            seen.add(h.lower())

    now = datetime.now(UTC)
    relevant: list[dict] = []
    for host in hosts:
        for inc in _status_feed.find_matching_incidents(
            feed, host=host, at_time=now, lookback_minutes=0, max_results=5,
        ):
            if not inc["is_ongoing"]:
                continue
            if any(r.get("id") == inc["id"] for r in relevant):
                continue
            relevant.append({
                "id": inc["id"],
                "title": inc["title"],
                "report_type": inc["report_type"],
                "starts_at": _iso_or_none(inc["starts_at"]),
                "ends_at": _iso_or_none(inc["ends_at"]),
                "affected_hosts": inc["affected_hosts"],
                "matched_host": inc.get("matched_host"),
            })

    return jsonify({
        "aggregate_state": aggregate_state or "unknown",
        "updated_at": attrs.get("updated_at"),
        "has_relevant_incident": bool(relevant),
        "relevant_incidents": relevant[:3],
        "configured_hosts": hosts,
    })


@app.route("/api/platform-stats")
@require_auth
def get_platform_stats():
    """Fetch public platform statistics.

    These stats come from the remote-backups.com /public/* endpoints and are
    only meaningful for the Cloud source.  When no remote_backups source is
    configured, each field is null (dashboard renders empty cards).
    """
    alerting_config, error_response = _load_visual_alerting_config_or_500()
    if error_response is not None:
        return error_response
    adapters, _ = _build_adapters(alerting_config)
    rb_adapter = _first_remote_backups_adapter(adapters)

    stats = {"storage": None, "backups_30d": None, "traffic_30d": None}
    if rb_adapter is None:
        return jsonify(stats)

    try:
        stats["storage"] = rb_adapter.get_public("/public/total-storage")
    except requests.RequestException:
        stats["storage"] = None
    try:
        stats["backups_30d"] = rb_adapter.get_public("/public/backups-30-days")
    except requests.RequestException:
        stats["backups_30d"] = None
    try:
        stats["traffic_30d"] = rb_adapter.get_public("/public/traffic-30-days")
    except requests.RequestException:
        stats["traffic_30d"] = None
    return jsonify(stats)


if __name__ == "__main__":
    if FLASK_DEBUG:
        app.run(host=WEBUI_HOST, port=WEBUI_PORT, debug=True)
    else:
        from waitress import serve
        serve(app, host=WEBUI_HOST, port=WEBUI_PORT)
