"""Pytest fixtures for the Playwright UI/E2E suite (`tests/ui/`).

Target selection
================

The suite supports two targets, picked via the ``--target`` CLI option:

- ``standalone`` (default) spawns the WebUI directly via
  ``python -m webui.app`` on ``http://127.0.0.1:5112`` with an isolated
  ``ALERTING_DATA_DIR`` and the local stdlib mock-API on
  ``http://127.0.0.1:18080``.
- ``docker`` brings up ``docker/docker-compose.qa.yml --profile demo`` on
  ``http://127.0.0.1:5113`` and tears it back down at session end.

Every page gets:

- ``page.clock.install(time=<RUN_NOW>)`` so the UI sees the exact same
  wall-clock the mock server is anchored on, and
- ``page.route("https://api.github.com/**", …)`` returning the running
  ``VERSION`` so the update badge never flaps.

Collected ``console.error`` / ``pageerror`` / 5xx responses are asserted
away at the end of each test via the ``console_watcher`` fixture.
"""

from __future__ import annotations

import sys
from pathlib import Path

import pytest

PROJECT_ROOT = Path(__file__).resolve().parents[2]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from tests.qa.harness import (
    EPHEMERAL_PASSWORD,
    DemoStack,
    DockerStack,
    login_http,
    read_version,
    start_demo_stack,
    start_docker_demo,
    stub_github_releases_route,
)

# ─── CLI options ────────────────────────────────────────────────────────
# ``--target`` is registered once in tests/conftest.py and shared across the
# ui and live suites. Only the Playwright-specific ``--headed`` lives here.

def pytest_addoption(parser: pytest.Parser) -> None:
    parser.addoption(
        "--headed",
        action="store_true",
        default=False,
        help="Run Playwright with a visible browser (default: headless).",
    )


# ─── Lazy playwright imports ────────────────────────────────────────────

@pytest.fixture(scope="session")
def _playwright():
    try:
        from playwright.sync_api import sync_playwright
    except ImportError as exc:  # pragma: no cover
        pytest.skip(f"playwright not installed: {exc}")
    with sync_playwright() as pw:
        yield pw


# ─── Stack fixtures ─────────────────────────────────────────────────────

@pytest.fixture(scope="session")
def target(pytestconfig: pytest.Config) -> str:
    return pytestconfig.getoption("--target")


@pytest.fixture(scope="session")
def demo_stack(target: str):
    """Spin up the chosen stack once per session and yield it to the tests."""
    stack: DemoStack | DockerStack
    if target == "standalone":
        stack = start_demo_stack()
    else:
        stack = start_docker_demo(start_alerting=False)
    try:
        yield stack
    finally:
        stack.stop()


@pytest.fixture
def reset_demo_state(demo_stack):
    """Restore the seeded JSON state after a state-mutating UI test."""
    try:
        yield
    finally:
        demo_stack.reseed()


@pytest.fixture(scope="session")
def demo_password() -> str:
    return EPHEMERAL_PASSWORD


@pytest.fixture(scope="session")
def demo_version() -> str:
    return read_version()


# ─── Browser & page ─────────────────────────────────────────────────────

@pytest.fixture(scope="session")
def browser(_playwright, pytestconfig: pytest.Config):
    headless = not pytestconfig.getoption("--headed")
    browser = _playwright.chromium.launch(headless=headless)
    try:
        yield browser
    finally:
        browser.close()


@pytest.fixture(scope="session")
def auth_storage_state(demo_stack, demo_password):
    """Log in once per session via the HTTP form, bank cookies for Playwright.

    The WebUI rate-limits ``/login`` at 10/min per IP — a per-test login would
    exhaust the bucket after ten tests.  ``storage_state`` lets every new
    ``BrowserContext`` start already-authenticated, so no test ever revisits
    ``/login``.  The ephemeral password is the same for both auth paths.
    """
    auth = login_http(demo_stack.base_url, demo_password)
    cookies = []
    for c in auth.session.cookies:
        cookies.append({
            "name": c.name,
            "value": c.value,
            "domain": c.domain,
            "path": c.path or "/",
            "secure": bool(c.secure),
            # ``requests`` doesn't persist Expires on session cookies, so we
            # mark them as session-scoped for Playwright too.
            "expires": -1,
            "httpOnly": True,
            "sameSite": "Lax",
        })
    return {"cookies": cookies, "origins": []}


@pytest.fixture
def context(browser, demo_stack, auth_storage_state):
    """Isolated BrowserContext per test — already authenticated via storage_state."""
    ctx = browser.new_context(
        base_url=demo_stack.base_url,
        viewport={"width": 1440, "height": 900},
        ignore_https_errors=True,
        storage_state=auth_storage_state,
    )
    try:
        yield ctx
    finally:
        ctx.close()


@pytest.fixture
def console_watcher():
    """Collect console errors / page errors / 5xx responses per test."""
    errors: list[str] = []

    class _Watcher:
        def attach(self, page) -> None:
            page.on("pageerror", lambda exc: errors.append(f"pageerror: {exc}"))
            page.on(
                "console",
                lambda msg: errors.append(f"console[{msg.type}]: {msg.text}")
                if msg.type in ("error",) else None,
            )
            page.on(
                "response",
                lambda resp: errors.append(
                    f"HTTP {resp.status} on {resp.url}"
                ) if resp.status >= 500 else None,
            )

        def assert_clean(self) -> None:
            if errors:
                raise AssertionError(
                    "Browser surfaced unexpected errors:\n  - " + "\n  - ".join(errors)
                )

    yield _Watcher()


@pytest.fixture
def page(context, demo_stack, demo_version, console_watcher):
    """Playwright ``Page`` instance pinned to ``RUN_NOW`` and auth-required."""
    page = context.new_page()
    # Pin the browser clock so chart rendering and time-ago labels are
    # stable: install() seeds the clock, then set_fixed_time() freezes it so
    # elapsed-time labels never advance mid-test.
    page.clock.install(time=demo_stack.run_now)
    page.clock.set_fixed_time(demo_stack.run_now)
    stub_github_releases_route(page, demo_version)
    console_watcher.attach(page)
    try:
        yield page
    finally:
        page.close()


@pytest.fixture
def logged_in_page(page, demo_stack):
    """Open ``/`` on an already-authenticated context and wait for the dashboard.

    The ``context`` fixture ships with pre-banked session cookies (see
    ``auth_storage_state``), so no ``/login`` round-trip is needed.
    """
    page.goto(f"{demo_stack.base_url}/", wait_until="domcontentloaded")
    # A rendered .ds-card implies both /api/datastores and /api/platform-stats
    # finished — neither renders cards before the data is in-hand.
    page.wait_for_selector(".ds-card", timeout=20_000)
    return page


# ─── Platform guard ─────────────────────────────────────────────────────

def pytest_collection_modifyitems(config: pytest.Config, items: list[pytest.Item]) -> None:
    """Skip Docker-target tests gracefully when Docker is not available."""
    if config.getoption("--target") != "docker":
        return
    import shutil
    if shutil.which("docker") is None:
        skip = pytest.mark.skip(reason="Docker CLI not available for --target=docker")
        for item in items:
            item.add_marker(skip)
