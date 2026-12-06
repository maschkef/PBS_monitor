"""Live read-only smoke suite.

Verifies that a live-wired WebUI in read-only mode:

- rejects mutating routes with HTTP 403 (``/api/alerting/config``,
  ``/api/alerting/test/notify``),
- answers every reading route with HTTP 200 and a shape the frontend can
  rely on,
- lets the two explicitly read-only POST probes (connection test,
  dry-run) through while still enforcing CSRF, and
- successfully executes exactly one ``python -m alerting.monitor`` cycle
  without raising a traceback, without touching the filesystem outside
  the sandbox data dir, and without emitting any external ntfy/heartbeat
  traffic (the seed forces those endpoints to empty strings).

The suite deliberately logs only aggregate counts so no datastore or
backup identifier leaks into CI output.
"""

from __future__ import annotations

import json
import os
import re
import subprocess
import sys
from pathlib import Path

import pytest

from tests.qa.demo_data import CLOUD_DS1_ID, PBS_DATASTORE_ID
from tests.qa.harness import PROJECT_ROOT, DemoStack, DockerStack

pytestmark = pytest.mark.live


# ─── Mutating routes are blocked ────────────────────────────────────────

def test_config_post_is_blocked(live_auth) -> None:
    r = live_auth.post("/api/alerting/config", json={"ntfy_url": "https://evil.example"})
    assert r.status_code == 403, f"expected 403, got {r.status_code}"


def test_test_notify_is_blocked(live_auth) -> None:
    r = live_auth.post(
        "/api/alerting/test/notify",
        json={"severity": "warning"},
    )
    assert r.status_code == 403, f"expected 403, got {r.status_code}"


# ─── Reading routes return 200 + valid schema ───────────────────────────

def _assert_json_object(r, keys: set[str]) -> dict:
    assert r.status_code == 200, f"unexpected status {r.status_code} for {r.url}"
    body = r.json()
    assert isinstance(body, dict), f"body is {type(body).__name__}, not dict"
    missing = keys - body.keys()
    assert not missing, f"missing keys: {sorted(missing)}"
    return body


def test_webui_info_is_readable(live_auth) -> None:
    body = _assert_json_object(
        live_auth.get("/api/webui/info"),
        {"version", "is_docker", "read_only"},
    )
    assert body["read_only"] is True, "live stack must be in read-only mode"


def test_health_is_readable(live_auth) -> None:
    body = _assert_json_object(
        live_auth.get("/api/health"),
        {"status", "sources"},
    )
    assert isinstance(body["sources"], list)


def test_datastores_is_readable_without_source_errors(live_auth) -> None:
    r = live_auth.get("/api/datastores")
    assert r.status_code == 200
    body = r.json()
    assert isinstance(body, list)
    assert len(body) >= 1
    assert "X-Source-Errors" not in r.headers, (
        "the live demo stack should never surface source errors"
    )
    for ds in body:
        for key in ("id", "name", "source_type", "source_id", "health", "metrics"):
            assert key in ds, f"datastore entry missing '{key}'"


def test_datastores_metrics_is_readable(live_auth) -> None:
    r = live_auth.get("/api/datastores/metrics")
    assert r.status_code == 200
    body = r.json()
    assert isinstance(body, list)


@pytest.mark.parametrize("ds_id", [CLOUD_DS1_ID, PBS_DATASTORE_ID])
def test_datastore_backups_is_readable(live_auth, ds_id: str) -> None:
    r = live_auth.get(f"/api/datastores/{ds_id}/backups")
    assert r.status_code == 200, r.text[:200]
    body = r.json()
    # The backup browser tolerates either a top-level list or a dict with
    # ``datastore_id`` / ``backups`` — assert the common minimum.
    if isinstance(body, dict):
        assert "backups" in body or "groups" in body or "namespaces" in body
    else:
        assert isinstance(body, list)


def test_platform_stats_is_readable(live_auth) -> None:
    r = live_auth.get("/api/platform-stats")
    assert r.status_code == 200
    body = r.json()
    assert isinstance(body, (dict, list))


def test_status_feed_is_readable(live_auth) -> None:
    r = live_auth.get("/api/status/feed")
    assert r.status_code == 200
    body = r.json()
    assert isinstance(body, dict)


def test_status_summary_is_readable(live_auth) -> None:
    r = live_auth.get("/api/status/summary")
    assert r.status_code == 200
    body = r.json()
    assert isinstance(body, dict)


# ─── Read-only POSTs with CSRF still work ──────────────────────────────

def test_dry_run_is_allowed(live_auth) -> None:
    r = live_auth.post("/api/alerting/test/dry-run", json={})
    assert r.status_code == 200, f"{r.status_code}: {r.text[:200]}"
    body = r.json()
    assert isinstance(body, dict)


def test_source_connection_test_is_allowed(live_auth) -> None:
    # Load the live config to grab the first source entry — the probe
    # validates the shape in-memory without touching the saved config.
    payload = live_auth.get("/api/alerting/config").json()
    cfg = payload.get("config") or {}
    source = (cfg.get("sources") or [None])[0]
    assert source is not None, "demo seed must provision at least one source"
    r = live_auth.post("/api/alerting/test/source", json={"source": source})
    assert r.status_code == 200, f"{r.status_code}: {r.text[:200]}"
    body = r.json()
    assert isinstance(body, dict)


# ─── alerting.monitor single-run smoke ─────────────────────────────────

_TRACEBACK_RE = re.compile(r"^Traceback \(most recent call last\):", re.MULTILINE)


def test_alerting_monitor_runs_once_cleanly(live_stack, target: str, tmp_path: Path) -> None:
    """Run exactly one monitor cycle and confirm it exits 0 without a traceback.

    For the standalone target the subprocess shares the stack's seeded data
    dir. For the docker target the background ``alerting`` daemon is not
    running, so we execute a single isolated one-shot ``alerting`` container
    against the shared ``qa-demo-data`` volume via ``compose run --rm --no-deps``.
    """
    if target == "standalone":
        assert isinstance(live_stack, DemoStack)
        env = {
            **os.environ,
            "ALERTING_DATA_DIR": str(live_stack.data_dir),
            "API_KEY": "demo-api-key",
            "PBS_HOMELAB_TOKEN": "demo-pbs-token",
            "DEMO_RUN_NOW": str(live_stack.run_now),
        }
        proc = subprocess.run(
            [sys.executable, "-m", "alerting.monitor"],
            env=env,
            cwd=str(PROJECT_ROOT),
            capture_output=True,
            text=True,
            timeout=120,
            check=False,
        )
    else:
        assert isinstance(live_stack, DockerStack)
        proc = subprocess.run(
            [
                "docker", "compose",
                "-f", str(live_stack.compose_file),
                "--profile", live_stack.profile,
                "run", "--rm", "--no-deps",
                "alerting",
                "python", "monitor.py",
            ],
            env={**os.environ, **live_stack.env},
            capture_output=True,
            text=True,
            timeout=180,
            check=False,
        )

    combined = (proc.stdout or "") + "\n" + (proc.stderr or "")
    traceback_lines = _TRACEBACK_RE.findall(combined)
    # Aggregate reporting — do not leak datastore names into pytest output.
    print(
        f"[alerting.monitor] exit={proc.returncode} "
        f"stdout_lines={len((proc.stdout or '').splitlines())} "
        f"stderr_lines={len((proc.stderr or '').splitlines())} "
        f"tracebacks={len(traceback_lines)}"
    )
    assert proc.returncode == 0, f"alerting.monitor exited with {proc.returncode}"
    assert not traceback_lines, "alerting.monitor produced a traceback"

    if target == "standalone":
        # Must only touch the sandbox data dir — a stray file outside it
        # would mean the daemon leaked state into the developer's $HOME.
        allowed_root = live_stack.data_dir.resolve()
        for root in (Path.home(), PROJECT_ROOT):
            for candidate in (
                root / ".pbs_monitor_state.json",
                root / "alerting" / "state.json.tmp",
            ):
                assert not candidate.exists() or allowed_root in candidate.resolve().parents, (
                    "alerting.monitor wrote state outside the sandbox"
                )


# ─── Cleanup guard: no outgoing ntfy / heartbeat ───────────────────────

def test_seed_has_no_external_push_targets(live_stack, live_auth) -> None:
    """The live suite relies on empty ntfy/heartbeat endpoints — confirm them."""
    payload = live_auth.get("/api/alerting/config").json()
    cfg = payload.get("config") or {}
    for key in ("ntfy_topic", "heartbeat_url", "heartbeat_fail_url"):
        value = cfg.get(key, "")
        # Redact unexpected values in the message so credentials never leak.
        assert value in ("", None), (
            f"{key} must be empty in read-only live mode "
            f"(got a non-empty value; length={len(str(value))})"
        )
    # Also verify we got back a dict so the JSON contract holds.
    assert isinstance(cfg, dict)
    # Not strictly required but useful for the aggregate report.
    print(f"[live-cfg] sources={len(cfg.get('sources') or [])}")

    _ = json  # keep json import used even when debugging prints change
