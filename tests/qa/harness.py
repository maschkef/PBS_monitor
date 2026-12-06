"""Shared process-management helpers for the QA pipeline.

Used by:
  - ``tests/ui/conftest.py``  — Playwright E2E suite
  - ``tests/qa/capture_media.py`` — screenshot / GIF generator
  - ``tests/live/conftest.py`` — live read-only smoke suite

Everything in here is designed to be *out-of-process*: the WebUI and the
mock API run as plain Python subprocesses so the test world is a byte-for-byte
match of the production entry points (``python -m webui.app``).
"""

from __future__ import annotations

import contextlib
import json
import os
import re
import secrets
import shutil
import socket
import subprocess
import sys
import tempfile
import time
from dataclasses import dataclass, field
from pathlib import Path

import requests

PROJECT_ROOT = Path(__file__).resolve().parents[2]
QA_DIR = Path(__file__).resolve().parent

STANDALONE_WEBUI_PORT = 5112
DOCKER_WEBUI_PORT = 5113
MOCK_API_PORT = 18080

# Same username/email conventions used across the real stack; secrets are
# generated per-test-session so no credential ever lands in a committed file.
EPHEMERAL_PASSWORD = "qa-" + secrets.token_hex(16)
EPHEMERAL_SECRET_KEY = secrets.token_hex(32)


# ─── Utilities ──────────────────────────────────────────────────────────

def pick_run_now() -> int:
    """Return an integer epoch rounded to the full minute.

    Honours ``DEMO_RUN_NOW`` from the environment so callers in different
    processes end up on the same anchor.
    """
    raw = os.environ.get("DEMO_RUN_NOW", "").strip()
    if raw:
        try:
            return int(raw)
        except ValueError:
            pass
    now = int(time.time())
    return now - (now % 60)


def _wait_tcp(host: str, port: int, timeout: float = 30.0) -> None:
    deadline = time.time() + timeout
    last_err: Exception | None = None
    while time.time() < deadline:
        try:
            with socket.create_connection((host, port), timeout=1):
                return
        except OSError as exc:
            last_err = exc
            time.sleep(0.2)
    raise TimeoutError(f"TCP {host}:{port} never opened within {timeout}s (last error: {last_err})")


def _wait_http_ok(url: str, timeout: float = 30.0, ok_status=(200, 302, 303)) -> None:
    deadline = time.time() + timeout
    last_err: Exception | None = None
    while time.time() < deadline:
        try:
            resp = requests.get(url, timeout=2, allow_redirects=False)
            if resp.status_code in ok_status:
                return
            last_err = RuntimeError(f"status={resp.status_code}")
        except requests.RequestException as exc:
            last_err = exc
        time.sleep(0.25)
    raise TimeoutError(f"{url} never returned {ok_status} within {timeout}s (last error: {last_err})")


# ─── Process management ─────────────────────────────────────────────────

@dataclass
class ProcHandle:
    name: str
    popen: subprocess.Popen
    port: int | None = None
    log_path: Path | None = None
    cleanup: list = field(default_factory=list)

    def stop(self) -> None:
        if self.popen.poll() is None:
            with contextlib.suppress(ProcessLookupError):
                self.popen.terminate()
            try:
                self.popen.wait(timeout=10)
            except subprocess.TimeoutExpired:
                with contextlib.suppress(ProcessLookupError):
                    self.popen.kill()
                self.popen.wait(timeout=5)
        for fn in reversed(self.cleanup):
            with contextlib.suppress(Exception):
                fn()


def _spawn(name: str, cmd: list[str], env: dict[str, str], cwd: Path | None = None,
           log_root: Path | None = None) -> ProcHandle:
    log_root = log_root or Path(tempfile.mkdtemp(prefix="pbs-qa-log-"))
    log_root.mkdir(parents=True, exist_ok=True)
    log_path = log_root / f"{name}.log"
    log_fp = log_path.open("w", encoding="utf-8")
    popen = subprocess.Popen(
        cmd,
        env={**os.environ, **env},
        cwd=str(cwd or PROJECT_ROOT),
        stdout=log_fp,
        stderr=subprocess.STDOUT,
    )
    return ProcHandle(name=name, popen=popen, log_path=log_path, cleanup=[log_fp.close])


# ─── Standalone demo stack ──────────────────────────────────────────────

@dataclass
class DemoStack:
    """Handles to a running Standalone demo stack.

    ``data_dir`` is a throw-away directory populated with a fresh seed.
    ``base_url`` is the authenticated WebUI endpoint.
    """

    base_url: str
    data_dir: Path
    run_now: int
    mock_api_base: str
    webui: ProcHandle
    mock_api: ProcHandle
    _tempdirs: list[Path] = field(default_factory=list)

    def stop(self) -> None:
        self.webui.stop()
        self.mock_api.stop()
        for td in self._tempdirs:
            with contextlib.suppress(Exception):
                shutil.rmtree(td, ignore_errors=True)

    def reseed(self) -> None:
        """Restore the seeded JSON state in ``data_dir`` between tests."""
        _seed_demo_data(self.data_dir, self.mock_api_base, self.run_now)


def _python() -> str:
    """Return the Python interpreter that started this process."""
    return sys.executable


def _seed_demo_data(data_dir: Path, mock_api_base: str, run_now: int) -> None:
    subprocess.check_call(
        [
            _python(), str(QA_DIR / "demo_seed.py"),
            "--data-dir", str(data_dir),
            "--mock-api-base", mock_api_base,
            "--run-now", str(run_now),
        ],
        env={**os.environ, "DEMO_RUN_NOW": str(run_now)},
    )


def start_demo_stack(
    *,
    webui_port: int = STANDALONE_WEBUI_PORT,
    mock_api_port: int = MOCK_API_PORT,
    password: str = EPHEMERAL_PASSWORD,
    secret_key: str = EPHEMERAL_SECRET_KEY,
    extra_env: dict[str, str] | None = None,
    run_now: int | None = None,
    log_root: Path | None = None,
) -> DemoStack:
    """Spin up the mock API, seed a temp data dir, and start the WebUI.

    Raises ``TimeoutError`` if any sub-process fails to come up.  Call
    ``stack.stop()`` to tear everything down.
    """
    run_now = run_now if run_now is not None else pick_run_now()
    extra_env = dict(extra_env or {})
    data_dir = Path(tempfile.mkdtemp(prefix="pbs-qa-data-"))
    cleanup_dirs = [data_dir]

    mock_api_env = {
        "MOCK_API_HOST": "127.0.0.1",
        "MOCK_API_PORT": str(mock_api_port),
        "DEMO_RUN_NOW": str(run_now),
        "PYTHONUNBUFFERED": "1",
    }
    mock_api = _spawn(
        "mock-api",
        [_python(), str(QA_DIR / "demo_mock_server.py")],
        env=mock_api_env,
        log_root=log_root,
    )
    webui: ProcHandle | None = None
    base_url = f"http://127.0.0.1:{webui_port}"
    try:
        _wait_tcp("127.0.0.1", mock_api_port, timeout=15)
        mock_api_base = f"http://127.0.0.1:{mock_api_port}"
        _wait_http_ok(f"{mock_api_base}/health", timeout=15, ok_status=(200,))

        _seed_demo_data(data_dir, mock_api_base, run_now)

        webui_env = {
            "ALERTING_DATA_DIR": str(data_dir),
            "WEBUI_HOST": "127.0.0.1",
            "WEBUI_PORT": str(webui_port),
            "WEBUI_PASSWORD": password,
            "WEBUI_SECRET_KEY": secret_key,
            "FLASK_DEBUG": "",
            "API_KEY": "demo-api-key",
            "PBS_HOMELAB_TOKEN": "demo-pbs-token",
            "PYTHONUNBUFFERED": "1",
            "DEMO_RUN_NOW": str(run_now),
            **extra_env,
        }
        webui = _spawn(
            "webui",
            [_python(), "-m", "webui.app"],
            env=webui_env,
            log_root=log_root,
        )
        try:
            _wait_http_ok(f"{base_url}/login", timeout=30, ok_status=(200,))
        except TimeoutError as exc:
            tail = ""
            if webui.log_path and webui.log_path.exists():
                tail = "\n--- webui log (tail) ---\n"
                tail += "\n".join(webui.log_path.read_text().splitlines()[-30:])
            raise RuntimeError(f"WebUI did not come up on {base_url}{tail}") from exc
    except Exception:
        if webui is not None:
            webui.stop()
        mock_api.stop()
        for td in cleanup_dirs:
            shutil.rmtree(td, ignore_errors=True)
        raise

    return DemoStack(
        base_url=base_url,
        data_dir=data_dir,
        run_now=run_now,
        mock_api_base=mock_api_base,
        webui=webui,
        mock_api=mock_api,
        _tempdirs=cleanup_dirs,
    )


# ─── Docker demo stack ──────────────────────────────────────────────────

@dataclass
class DockerStack:
    base_url: str
    compose_file: Path
    password: str
    env_file: Path | None = None
    run_now: int = 0
    profile: str = "demo"
    env: dict[str, str] = field(default_factory=dict)

    def stop(self) -> None:
        compose_down(
            self.compose_file,
            profile=self.profile,
            env_file=self.env_file,
            env=self.env,
        )

    def reseed(self) -> None:
        """Restore the seeded JSON state inside ``qa-demo-data`` between tests."""
        merged_env = {**os.environ, **self.env}
        base_cmd = ["docker", "compose", "-f", str(self.compose_file)]
        if self.env_file is not None:
            base_cmd += ["--env-file", str(self.env_file)]
        base_cmd += ["--profile", self.profile]
        subprocess.run(
            [*base_cmd, "run", "--rm", "--no-deps", "seeder"],
            env=merged_env,
            check=True,
            timeout=60,
        )
        subprocess.run(
            [
                *base_cmd,
                "exec", "-T", "-u", "root", "webui",
                "sh", "-c", "chown -R pbs:pbs /app/data && chmod 640 /app/data/*.json",
            ],
            env=merged_env,
            check=True,
            timeout=30,
        )


def compose_up(
    compose_file: Path,
    *,
    profile: str,
    env: dict[str, str] | None = None,
    env_file: Path | None = None,
    services: list[str] | None = None,
    timeout: int = 300,
) -> None:
    cmd = ["docker", "compose", "-f", str(compose_file)]
    if env_file is not None:
        cmd += ["--env-file", str(env_file)]
    cmd += ["--profile", profile, "up", "-d", "--build"]
    if services:
        cmd += services
    subprocess.run(
        cmd, env={**os.environ, **(env or {})}, check=True, timeout=timeout,
    )


def compose_down(
    compose_file: Path,
    *,
    profile: str | None = None,
    env_file: Path | None = None,
    env: dict[str, str] | None = None,
) -> None:
    """Tear down the compose stack.

    ``docker compose down`` without ``--profile`` leaves profile-scoped
    services running, so the profile must thread through from the ``up`` call.
    """
    cmd = ["docker", "compose", "-f", str(compose_file)]
    if env_file is not None:
        cmd += ["--env-file", str(env_file)]
    if profile is not None:
        cmd += ["--profile", profile]
    cmd += ["down", "--volumes", "--remove-orphans"]
    with contextlib.suppress(subprocess.CalledProcessError):
        subprocess.run(
            cmd,
            env={**os.environ, **(env or {})},
            check=True,
            timeout=120,
        )


def start_docker_demo(
    *,
    compose_file: Path | None = None,
    webui_port: int = DOCKER_WEBUI_PORT,
    mock_api_port: int = MOCK_API_PORT,
    password: str = EPHEMERAL_PASSWORD,
    secret_key: str = EPHEMERAL_SECRET_KEY,
    run_now: int | None = None,
    read_only: bool = False,
    start_alerting: bool = True,
) -> DockerStack:
    """Bring up ``docker-compose.qa.yml --profile demo`` and wait until ready.

    Requires a running Docker daemon.  The caller is responsible for calling
    ``stack.stop()``.  ``read_only=True`` turns on the WebUI's read-only guard.
    Setting ``start_alerting=False`` leaves the background ``alerting`` daemon
    stopped (and still builds its image) so one-shot runs or UI tests do not
    race with a daemon cycle.
    """
    compose_file = compose_file or (PROJECT_ROOT / "docker" / "docker-compose.qa.yml")
    run_now = run_now if run_now is not None else pick_run_now()
    env = {
        "WEBUI_PASSWORD": password,
        "WEBUI_SECRET_KEY": secret_key,
        "WEBUI_READ_ONLY": "1" if read_only else "",
        "QA_WEBUI_PORT": str(webui_port),
        "QA_MOCK_PORT": str(mock_api_port),
        "DEMO_RUN_NOW": str(run_now),
        "API_KEY": "demo-api-key",
        "PBS_HOMELAB_TOKEN": "demo-pbs-token",
    }
    if start_alerting:
        compose_up(compose_file, profile="demo", env=env)
    else:
        compose_up(compose_file, profile="demo", env=env, services=["mock-api", "webui"])
        subprocess.run(
            [
                "docker", "compose",
                "-f", str(compose_file),
                "--profile", "demo",
                "build", "alerting",
            ],
            env={**os.environ, **env},
            check=True,
            timeout=300,
        )
    base_url = f"http://127.0.0.1:{webui_port}"
    try:
        _wait_http_ok(f"{base_url}/login", timeout=120, ok_status=(200,))
    except TimeoutError:
        compose_down(compose_file, profile="demo", env=env)
        raise
    return DockerStack(
        base_url=base_url,
        compose_file=compose_file,
        password=password,
        run_now=run_now,
        env=env,
    )


# ─── Authenticated HTTP session ─────────────────────────────────────────

_CSRF_RE = re.compile(r'name="csrf-token"\s+content="([^"]+)"')
_NONCE_RE = re.compile(r'name="_nonce"\s+value="([^"]+)"')


@dataclass
class AuthSession:
    base_url: str
    session: requests.Session
    csrf_token: str

    def get(self, path: str, **kw):
        return self.session.get(self._url(path), **kw)

    def post(self, path: str, **kw):
        headers = kw.pop("headers", {}) or {}
        headers.setdefault("X-CSRF-Token", self.csrf_token)
        return self.session.post(self._url(path), headers=headers, **kw)

    def delete(self, path: str, **kw):
        headers = kw.pop("headers", {}) or {}
        headers.setdefault("X-CSRF-Token", self.csrf_token)
        return self.session.delete(self._url(path), headers=headers, **kw)

    def _url(self, path: str) -> str:
        return self.base_url.rstrip("/") + path


def login_http(base_url: str, password: str, *, timeout: float = 10.0) -> AuthSession:
    """Perform the regular 2-step login and extract the per-session CSRF token."""
    sess = requests.Session()
    r = sess.get(f"{base_url}/login", timeout=timeout)
    r.raise_for_status()
    nonce_match = _NONCE_RE.search(r.text)
    if not nonce_match:
        raise RuntimeError("login form nonce missing")
    r = sess.post(
        f"{base_url}/login",
        data={"_nonce": nonce_match.group(1), "password": password},
        allow_redirects=False,
        timeout=timeout,
    )
    if r.status_code not in (302, 303):
        raise RuntimeError(f"login failed: HTTP {r.status_code}")
    r = sess.get(f"{base_url}/", timeout=timeout)
    r.raise_for_status()
    csrf_match = _CSRF_RE.search(r.text)
    if not csrf_match:
        raise RuntimeError("CSRF token meta tag missing from dashboard")
    return AuthSession(base_url=base_url, session=sess, csrf_token=csrf_match.group(1))


# ─── Playwright helpers ────────────────────────────────────────────────

def stub_github_releases_route(page, current_version: str) -> None:
    """Install a ``page.route`` that short-circuits all GitHub release checks.

    Returning the running version both for ``/releases/latest`` and the
    list endpoint guarantees the dashboard's update badge stays hidden and
    the About-tab "check for updates" button reports "Up to date".
    """
    stub_payload = {
        "tag_name": f"v{current_version}",
        "html_url": "https://github.com/maschkef/PBS_monitor/releases",
        "prerelease": "-" in current_version,
    }

    def handler(route):  # pragma: no cover - exercised only in Playwright
        url = route.request.url
        if url.endswith("/releases"):
            route.fulfill(status=200, json=[stub_payload])
        else:
            route.fulfill(status=200, json=stub_payload)

    page.route("https://api.github.com/**", handler)


def playwright_login(page, base_url: str, password: str) -> None:
    """Drive the regular login form via Playwright and land on the dashboard.

    Assumes ``stub_github_releases_route`` has already been installed, if the
    caller cares about avoiding real network traffic.
    """
    page.goto(f"{base_url}/login", wait_until="domcontentloaded")
    page.fill("input[name=password]", password)
    page.click("button[type=submit]")
    page.wait_for_url(re.compile(r"/(?:#.*)?$"), timeout=10_000)


def read_version() -> str:
    """Return the current version from the repo's ``VERSION`` file."""
    txt = (PROJECT_ROOT / "VERSION").read_text().strip()
    return txt or "0.0.0"


__all__ = [
    "EPHEMERAL_PASSWORD",
    "EPHEMERAL_SECRET_KEY",
    "PROJECT_ROOT",
    "AuthSession",
    "DemoStack",
    "DockerStack",
    "login_http",
    "pick_run_now",
    "playwright_login",
    "read_version",
    "start_demo_stack",
    "start_docker_demo",
    "stub_github_releases_route",
]


# ─── CLI self-test (manual) ─────────────────────────────────────────────

def _cli() -> int:
    """``python -m tests.qa.harness --start`` keeps a stack alive for inspection."""
    import argparse
    parser = argparse.ArgumentParser()
    parser.add_argument("--target", choices=["standalone", "docker"], default="standalone")
    parser.add_argument("--hold", action="store_true", help="Block until Ctrl+C")
    args = parser.parse_args()

    stack = (
        start_demo_stack() if args.target == "standalone" else start_docker_demo()
    )
    print(json.dumps({
        "base_url": stack.base_url,
        "password": EPHEMERAL_PASSWORD,
        "run_now": stack.run_now,
    }, indent=2))
    if not args.hold:
        stack.stop()
        return 0
    try:
        while True:
            time.sleep(60)
    except KeyboardInterrupt:
        pass
    finally:
        stack.stop()
    return 0


if __name__ == "__main__":
    raise SystemExit(_cli())
