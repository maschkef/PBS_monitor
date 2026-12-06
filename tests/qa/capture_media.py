"""Playwright-driven screenshot & GIF generator for the PBS Monitor WebUI.

Writes 1440×900 PNGs to ``screenshots/`` and 1100-px-wide GIFs to
``screenshots/demos/``. The media produced here is what the README and the
per-module docs link to, so the on-disk layout is intentionally stable —
re-running the generator overwrites the existing files.

Usage::

    python -m tests.qa.capture_media --target standalone
    python -m tests.qa.capture_media --target docker

The Cron settings tab looks different depending on whether the WebUI
believes it is running under Docker (``/.dockerenv`` or
``DOCKER_ENV=true``). Each target therefore writes a slightly different set
of files; run both targets to get full coverage.

Prerequisites: ``ffmpeg`` in ``$PATH`` and ``playwright install chromium``.
"""

from __future__ import annotations

import argparse
import contextlib
import json
import shutil
import subprocess
import sys
import tempfile
import time
from pathlib import Path

try:
    from playwright.sync_api import Error as PlaywrightError
    from playwright.sync_api import Page, sync_playwright
except ImportError as exc:  # pragma: no cover
    sys.stderr.write(f"playwright not installed: {exc}\n")
    raise

PROJECT_ROOT = Path(__file__).resolve().parents[2]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from tests.qa.demo_data import (
    CLOUD_DS1_ID,
    CLOUD_DS1_NAME,
    CLOUD_DS2_ID,
    CLOUD_DS2_NAME,
)
from tests.qa.harness import (
    EPHEMERAL_PASSWORD,
    DemoStack,
    login_http,
    read_version,
    start_demo_stack,
    start_docker_demo,
    stub_github_releases_route,
)

VIEWPORT = {"width": 1440, "height": 900}
GIF_WIDTH = 1100
# FPS 8 + 48-colour palette keeps the usage-history-zoom GIF under the 1.5 MB
# target (chart gradients otherwise blow the palette). slow_mo compensates for
# the lower frame rate so playback still feels smooth.
GIF_FPS = 8
GIF_PALETTE_COLORS = 48
GIF_SLOW_MO_MS = 300
SCREENSHOTS_DIR = PROJECT_ROOT / "screenshots"
DEMOS_DIR = SCREENSHOTS_DIR / "demos"

# Injected into video-recording contexts only: draws a bright orange dot that
# follows the Playwright-driven cursor and a ripple on every mousedown. Without
# this the recordings have no visible cursor at all.
_CURSOR_OVERLAY_JS = r"""
(() => {
  // Suppress every text selection during the recording. Register on window
  // immediately (before <html> exists) so it is active from the first frame.
  window.addEventListener('selectstart', (e) => e.preventDefault(), true);

  const install = () => {
    const root = document.documentElement || document.body;
    if (!root || document.getElementById('pbs-qa-cursor')) return;

    const style = document.createElement('style');
    style.textContent = `
      *, *::before, *::after {
        user-select: none !important;
        -webkit-user-select: none !important;
      }
      #pbs-qa-cursor {
        position: fixed; width: 22px; height: 22px; border-radius: 50%;
        background: rgba(255, 90, 0, 0.85); border: 2px solid #fff;
        box-shadow: 0 0 6px rgba(0,0,0,0.5);
        pointer-events: none; z-index: 2147483647;
        transform: translate(-50%, -50%); transition: opacity 0.1s;
        opacity: 0;
      }
      .pbs-qa-ripple {
        position: fixed; width: 10px; height: 10px; border-radius: 50%;
        border: 3px solid rgba(255, 90, 0, 0.9);
        pointer-events: none; z-index: 2147483647;
        transform: translate(-50%, -50%);
        animation: pbs-qa-ripple-anim 650ms ease-out forwards;
      }
      @keyframes pbs-qa-ripple-anim {
        0%   { width: 10px; height: 10px; opacity: 1; }
        100% { width: 70px; height: 70px; opacity: 0; }
      }
    `;
    root.appendChild(style);

    const dot = document.createElement('div');
    dot.id = 'pbs-qa-cursor';
    root.appendChild(dot);

    window.addEventListener('mousemove', (e) => {
      dot.style.left = e.clientX + 'px';
      dot.style.top  = e.clientY + 'px';
      dot.style.opacity = '1';
    }, true);

    window.addEventListener('mousedown', (e) => {
      const host = document.documentElement || document.body;
      if (!host) return;
      const r = document.createElement('div');
      r.className = 'pbs-qa-ripple';
      r.style.left = e.clientX + 'px';
      r.style.top  = e.clientY + 'px';
      r.addEventListener('animationend', () => r.remove(), { once: true });
      host.appendChild(r);
      setTimeout(() => r.remove(), 700);
    }, true);
  };

  if (document.documentElement) {
    install();
  } else {
    window.addEventListener('DOMContentLoaded', install, { once: true });
  }
})();
"""

SETTINGS_TABS = [
    ("notify", "notifications"),
    ("thresholds", "thresholds"),
    ("quiet", "quiet-hours"),
    ("learning", "schedule-learning"),
    ("history", "history"),
    ("status-feed", "status-feed"),
    ("sources", "sources"),
    ("cron", "cron"),
    ("about", "about"),
]


# ─── Boot stack + Playwright context ───────────────────────────────────

def _bank_storage_state(base_url: str, password: str) -> dict:
    auth = login_http(base_url, password)
    cookies = []
    for c in auth.session.cookies:
        cookies.append({
            "name": c.name,
            "value": c.value,
            "domain": c.domain,
            "path": c.path or "/",
            "secure": bool(c.secure),
            "expires": -1,
            "httpOnly": True,
            "sameSite": "Lax",
        })
    return {"cookies": cookies, "origins": []}


def _new_context(browser, stack, storage_state, *, record_video_dir: Path | None = None):
    kwargs = {
        "base_url": stack.base_url,
        "viewport": VIEWPORT,
        "color_scheme": "dark",
        "ignore_https_errors": True,
        "storage_state": storage_state,
    }
    if record_video_dir is not None:
        kwargs["record_video_dir"] = str(record_video_dir)
        kwargs["record_video_size"] = VIEWPORT
    ctx = browser.new_context(**kwargs)
    if record_video_dir is not None:
        ctx.add_init_script(_CURSOR_OVERLAY_JS)
    return ctx


def _stub_webui_info_route(page: Page, version: str, *, is_docker: bool) -> None:
    """Replace ``/api/webui/info`` with a sanitized demo payload.

    The real endpoint leaks the author's local ``PROJECT_ROOT`` and
    ``sys.executable`` into the Cron Setup tab. The stub swaps them for a
    plausible example so the screenshots don't reveal author paths.
    """
    payload = {
        "read_only": False,
        "is_docker": is_docker,
        "version": version,
        "alerting_path": "/opt/PBS_monitor/alerting",
        "python_executable": "/usr/bin/python3",
    }

    def handler(route):  # pragma: no cover - Playwright-only
        route.fulfill(status=200, json=payload)

    page.route("**/api/webui/info", handler)


_DEMO_STATUS_FEED_URL = "https://status.remote-backups.com/index.json"
_DEMO_CLOUD_API_BASE = "https://api.remote-backups.com"
_DEMO_PBS_BASE_URL = "https://pbs.home.lan:8007"


def _replace_urls_in_json(obj, replacements: list[tuple[str, str]]):
    if isinstance(obj, str):
        for real_url, fake_url in replacements:
            obj = obj.replace(real_url, fake_url)
        return obj
    if isinstance(obj, list):
        return [_replace_urls_in_json(item, replacements) for item in obj]
    if isinstance(obj, dict):
        return {k: _replace_urls_in_json(v, replacements) for k, v in obj.items()}
    return obj


def _stub_demo_config_urls_route(page: Page) -> None:
    """Cosmetically mask local mock-API URLs in Settings and source test output."""
    real_source_urls: dict[str, tuple[str, str]] = {}

    def config_handler(route):  # pragma: no cover - Playwright-only
        if route.request.method != "GET":
            route.continue_()
            return
        resp = route.fetch()
        try:
            data = resp.json()
        except (ValueError, TypeError, PlaywrightError):
            route.fulfill(response=resp)
            return
        cfg = data.get("config") if isinstance(data, dict) else None
        if isinstance(cfg, dict):
            if cfg.get("api_base"):
                cfg["api_base"] = _DEMO_CLOUD_API_BASE
            status_feed = cfg.get("status_feed")
            if isinstance(status_feed, dict) and status_feed.get("url"):
                status_feed["url"] = _DEMO_STATUS_FEED_URL
            for src in cfg.get("sources") or []:
                if not isinstance(src, dict):
                    continue
                src_id = src.get("id", "")
                if src.get("type") == "remote_backups" and src.get("api_base"):
                    real_source_urls[src_id] = (src["api_base"], _DEMO_CLOUD_API_BASE)
                    src["api_base"] = _DEMO_CLOUD_API_BASE
                elif src.get("type") == "pbs" and src.get("base_url"):
                    real_source_urls[src_id] = (src["base_url"], _DEMO_PBS_BASE_URL)
                    src["base_url"] = _DEMO_PBS_BASE_URL
        route.fulfill(response=resp, json=data)

    def test_source_handler(route):  # pragma: no cover - Playwright-only
        if route.request.method != "POST":
            route.continue_()
            return
        try:
            payload = route.request.post_data_json
        except (ValueError, TypeError, PlaywrightError):
            route.continue_()
            return
        src = payload.get("source") if isinstance(payload, dict) else None
        if not isinstance(src, dict):
            route.continue_()
            return
        pair = real_source_urls.get(src.get("id", ""))
        if not pair:
            route.continue_()
            return
        real_url, fake_url = pair
        if src.get("type") == "remote_backups" and src.get("api_base") == fake_url:
            src["api_base"] = real_url
        elif src.get("type") == "pbs" and src.get("base_url") == fake_url:
            src["base_url"] = real_url
        else:
            route.continue_()
            return
        resp = route.fetch(post_data=json.dumps(payload))
        try:
            body = resp.json()
        except (ValueError, TypeError, PlaywrightError):
            route.fulfill(response=resp)
            return
        sanitized = _replace_urls_in_json(body, [(real_url, fake_url)])
        route.fulfill(response=resp, json=sanitized)

    page.route("**/api/alerting/config", config_handler)
    page.route("**/api/alerting/test/source", test_source_handler)


def _prepare_page(page: Page, stack, version: str, *, is_docker: bool) -> None:
    page.clock.install(time=stack.run_now)
    page.clock.set_fixed_time(stack.run_now)
    stub_github_releases_route(page, version)
    _stub_webui_info_route(page, version, is_docker=is_docker)
    _stub_demo_config_urls_route(page)
    page.goto(f"{stack.base_url}/", wait_until="domcontentloaded")
    page.wait_for_selector(".ds-card", timeout=20_000)
    _apply_theme(page, light=False)


def _apply_theme(page: Page, *, light: bool) -> None:
    page.evaluate(
        """({light}) => {
            const cls = document.documentElement.classList;
            cls.remove('theme-light', 'theme-dark');
            cls.add(light ? 'theme-light' : 'theme-dark');
            try { localStorage.setItem('theme', light ? 'light' : 'dark'); } catch (_) {}
        }""",
        {"light": light},
    )
    page.wait_for_timeout(200)


# ─── Screenshots ────────────────────────────────────────────────────────

def _snap(page: Page, path: Path) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    page.screenshot(path=str(path), full_page=False, type="png")
    print(f"  wrote {path.relative_to(PROJECT_ROOT)}")


def capture_screenshots(page: Page, stack, password: str, target: str) -> None:
    SCREENSHOTS_DIR.mkdir(exist_ok=True)
    import re

    # 01 — Login (only needs the login route, drop the pre-auth cookie first).
    page.context.clear_cookies()
    page.goto(f"{stack.base_url}/login", wait_until="domcontentloaded")
    page.wait_for_selector("input[name=password]", timeout=5_000)
    _apply_theme(page, light=False)
    _snap(page, SCREENSHOTS_DIR / "01_login.png")

    # Re-auth for the rest of the session. The caller banked storage state
    # before calling us; the easiest way back is to log in via the form.
    page.fill("input[name=password]", password)
    page.click("button[type=submit]")
    page.wait_for_selector(".ds-card", timeout=20_000)

    # 02/03 — Dark/Light overview.
    _apply_theme(page, light=False)
    _snap(page, SCREENSHOTS_DIR / "02_overview-dark.png")
    _apply_theme(page, light=True)
    _snap(page, SCREENSHOTS_DIR / "03_overview-light.png")
    _apply_theme(page, light=False)

    # 04 — Alerting panel on the offsite datastore (acknowledged alert visible).
    card_offsite = page.locator(f".ds-card:has-text('{CLOUD_DS2_NAME}')").first
    card_offsite.scroll_into_view_if_needed()
    card_offsite.get_by_role("button", name=re.compile("Show Alerting", re.IGNORECASE)).click()
    page.wait_for_selector(".alert-item", timeout=5_000)
    card_offsite.locator(".alert-summary-grid").first.evaluate(
        "el => el.closest('.section').scrollIntoView({block: 'start'})"
    )
    page.wait_for_timeout(200)
    _snap(page, SCREENSHOTS_DIR / "04_alerting-panel.png")
    card_offsite.get_by_role("button", name=re.compile("Hide Alerting", re.IGNORECASE)).click()

    # 05 — Backup browser on the prod datastore.
    card_prod = page.locator(f".ds-card:has-text('{CLOUD_DS1_NAME}')").first
    card_prod.scroll_into_view_if_needed()
    with page.expect_response(
        lambda r: f"/api/datastores/{CLOUD_DS1_ID}/backups" in r.url and r.ok,
        timeout=15_000,
    ):
        card_prod.get_by_role("button", name=re.compile("Browse Backups", re.IGNORECASE)).click()
    page.wait_for_selector(".browser-group", timeout=10_000)
    _snap(page, SCREENSHOTS_DIR / "05_backup-browser.png")
    card_prod.get_by_role("button", name=re.compile("Hide Backups", re.IGNORECASE)).click()

    # 06 — Usage history chart on the offsite datastore.
    with page.expect_response(
        lambda r: f"/api/datastores/{CLOUD_DS2_ID}/storage-history" in r.url and r.ok,
        timeout=20_000,
    ):
        card_offsite.get_by_role("button", name=re.compile("Show Usage History", re.IGNORECASE)).click()
    page.wait_for_selector(".chart-wrap", timeout=10_000)
    card_offsite.locator(".chart-wrap").first.evaluate(
        "el => el.scrollIntoView({block: 'center'})"
    )
    page.wait_for_timeout(200)
    _snap(page, SCREENSHOTS_DIR / "06_usage-history-chart.png")
    card_offsite.get_by_role("button", name=re.compile("Hide Usage History", re.IGNORECASE)).click()

    # 07 — Notification log modal.
    with page.expect_response(
        lambda r: r.url.endswith("/api/alerting/notification-log") and r.ok,
        timeout=10_000,
    ):
        page.locator("button[onclick='openLogModal()']").click()
    page.wait_for_selector("#logModal", state="visible", timeout=5_000)
    _snap(page, SCREENSHOTS_DIR / "07_notification-log.png")
    page.locator("#logModal button.modal-close, #logModal [data-close='logModal']").first.click() \
        if page.locator("#logModal button.modal-close, #logModal [data-close='logModal']").count() \
        else page.keyboard.press("Escape")
    page.wait_for_selector("#logModal", state="hidden", timeout=5_000)

    # 08 — Status feed modal.
    with page.expect_response(
        lambda r: "/api/status/feed" in r.url and r.ok,
        timeout=15_000,
    ):
        page.evaluate("openStatusFeedModal()")
    page.wait_for_selector("#statusFeedModal", state="visible", timeout=5_000)
    page.wait_for_selector("#statusFeedBody *", timeout=5_000)
    _snap(page, SCREENSHOTS_DIR / "08_status-feed.png")
    page.keyboard.press("Escape")
    page.wait_for_selector("#statusFeedModal", state="hidden", timeout=5_000)

    # 09+ — Settings tabs. The cron tab is captured with a target-aware name.
    with page.expect_response(
        lambda r: r.url.endswith("/api/alerting/config") and r.ok,
        timeout=15_000,
    ):
        page.locator("button[onclick=\"openModal('settingsModal')\"]").click()
    page.wait_for_selector("#settingsModal", state="visible", timeout=5_000)
    for idx, (tab, label) in enumerate(SETTINGS_TABS, start=9):
        page.locator(f"button[onclick^=\"switchTab('tab-{tab}'\"]").click()
        page.wait_for_selector(f"#tab-{tab}.tab-panel.active", state="visible", timeout=2_000)
        if tab == "cron":
            flavor = "docker" if target == "docker" else "no-docker"
            _snap(page, SCREENSHOTS_DIR / f"{idx:02d}_settings-cron-{flavor}.png")
        else:
            _snap(page, SCREENSHOTS_DIR / f"{idx:02d}_settings-{label}.png")
    page.keyboard.press("Escape")
    page.wait_for_selector("#settingsModal", state="hidden", timeout=5_000)


# ─── GIFs ──────────────────────────────────────────────────────────────

def _ffmpeg_webm_to_gif(src: Path, dst: Path) -> None:
    """Convert a WEBM recording to an animated GIF via the 2-pass palette flow.

    Palette is capped at 64 colours with Bayer dithering — for flat-UI
    recordings this is enough and keeps the file size below the 1.5 MB target.
    """
    tmp_palette = Path(tempfile.mkstemp(suffix=".png", prefix="palette-")[1])
    scale_filter = f"fps={GIF_FPS},scale={GIF_WIDTH}:-1:flags=lanczos"
    try:
        subprocess.check_call([
            "ffmpeg", "-y", "-i", str(src),
            "-vf", f"{scale_filter},palettegen=max_colors={GIF_PALETTE_COLORS}:stats_mode=diff",
            str(tmp_palette),
        ], stderr=subprocess.DEVNULL, stdout=subprocess.DEVNULL)
        subprocess.check_call([
            "ffmpeg", "-y", "-i", str(src), "-i", str(tmp_palette),
            "-lavfi",
            f"{scale_filter}[x];[x][1:v]paletteuse=dither=bayer:bayer_scale=5:diff_mode=rectangle",
            str(dst),
        ], stderr=subprocess.DEVNULL, stdout=subprocess.DEVNULL)
    finally:
        with contextlib.suppress(FileNotFoundError):
            tmp_palette.unlink()
    size_mb = dst.stat().st_size / (1024 * 1024)
    print(f"  wrote {dst.relative_to(PROJECT_ROOT)}  ({size_mb:.2f} MB)")
    if size_mb > 1.5:
        print(f"    WARNING: {dst.name} exceeds the 1.5 MB target.")


def _record_scenario(browser, stack, storage_state, version, run_scenario, *, is_docker: bool):
    """Record one Playwright scenario to a WEBM and return the WEBM path."""
    tmpdir = Path(tempfile.mkdtemp(prefix="pbs-gif-"))
    ctx = _new_context(browser, stack, storage_state, record_video_dir=tmpdir)
    page = ctx.new_page()
    _prepare_page(page, stack, version, is_docker=is_docker)
    try:
        run_scenario(page)
    finally:
        video = page.video
        page.close()
        ctx.close()
    if video is None:
        raise RuntimeError("Playwright produced no video — record_video_dir misconfigured?")
    return Path(video.path())


def _scenario_usage_history_zoom(page: Page) -> None:
    import re
    card = page.locator(f".ds-card:has-text('{CLOUD_DS2_NAME}')").first
    card.scroll_into_view_if_needed()
    with page.expect_response(
        lambda r: f"/api/datastores/{CLOUD_DS2_ID}/storage-history" in r.url and r.ok,
        timeout=20_000,
    ):
        card.get_by_role("button", name=re.compile("Show Usage History", re.IGNORECASE)).click()
    page.wait_for_selector(".chart-wrap", timeout=10_000)
    chart = card.locator(".chart-wrap").first
    chart.evaluate("el => el.scrollIntoView({block: 'center'})")
    page.wait_for_timeout(400)
    box = chart.bounding_box()
    if not box:
        return
    x0 = box["x"] + box["width"] * 0.25
    y = box["y"] + box["height"] / 2
    x1 = box["x"] + box["width"] * 0.65
    page.mouse.move(x0, y, steps=8)
    page.mouse.down()
    page.mouse.move(x1, y, steps=12)
    with page.expect_response(
        lambda r: f"/api/datastores/{CLOUD_DS2_ID}/storage-history" in r.url
        and "from=" in r.url
        and r.ok,
        timeout=15_000,
    ):
        page.mouse.up()
    page.wait_for_timeout(500)
    legend = card.locator(".chart-legend-item").first
    if legend.count():
        legend.click()
        # >500 ms between clicks so the browser doesn't treat this as a
        # double-click (text selection itself is blocked by the overlay).
        page.wait_for_timeout(550)
        legend.click()
    page.wait_for_timeout(250)


def _scenario_sources_connection_test(page: Page) -> None:
    import re
    with page.expect_response(
        lambda r: r.url.endswith("/api/alerting/config") and r.ok,
        timeout=15_000,
    ):
        page.locator("button[onclick=\"openModal('settingsModal')\"]").click()
    page.wait_for_selector("#settingsModal", state="visible", timeout=5_000)
    page.wait_for_timeout(600)
    page.locator("button[onclick^=\"switchTab('tab-sources'\"]").click()
    page.wait_for_selector("#tab-sources.tab-panel.active", state="visible", timeout=2_000)
    page.wait_for_timeout(600)
    test_btn = page.locator("#tab-sources").get_by_role("button", name=re.compile("Test", re.IGNORECASE)).first
    with page.expect_response(
        lambda r: r.url.endswith("/api/alerting/test/source") and r.ok,
        timeout=10_000,
    ):
        test_btn.click()
    page.wait_for_timeout(900)


def _scenario_alerting_workflow(page: Page) -> None:
    import re
    card = page.locator(f".ds-card:has-text('{CLOUD_DS2_NAME}')").first
    card.scroll_into_view_if_needed()
    card.get_by_role("button", name=re.compile("Show Alerting", re.IGNORECASE)).click()
    page.wait_for_selector(".alert-item", timeout=5_000)
    card.locator(".alert-summary-grid").first.evaluate(
        "el => el.closest('.section').scrollIntoView({block: 'start'})"
    )
    page.wait_for_timeout(700)
    unack = card.get_by_role("button", name=re.compile("Unacknowledge", re.IGNORECASE)).first
    page.once("dialog", lambda d: d.accept())
    with page.expect_response(
        lambda r: "/api/alerting/unacknowledge-alarm" in r.url and r.request.method == "POST",
        timeout=10_000,
    ):
        unack.click()
    page.wait_for_timeout(900)


def _scenario_backup_browser_and_status(page: Page) -> None:
    import re
    card = page.locator(f".ds-card:has-text('{CLOUD_DS1_NAME}')").first
    card.scroll_into_view_if_needed()
    with page.expect_response(
        lambda r: f"/api/datastores/{CLOUD_DS1_ID}/backups" in r.url and r.ok,
        timeout=15_000,
    ):
        card.get_by_role("button", name=re.compile("Browse Backups", re.IGNORECASE)).click()
    page.wait_for_selector(".browser-group", timeout=10_000)
    first_group_head = card.locator(".browser-group .browser-group-head, .browser-group summary").first
    if first_group_head.count():
        first_group_head.evaluate("el => el.scrollIntoView({block: 'center'})")
        page.wait_for_timeout(500)
        first_group_head.click()
        page.wait_for_timeout(800)
    banner = page.locator("#statusBanner")
    if banner.count() and banner.is_visible():
        banner.evaluate("el => el.scrollIntoView({block: 'center'})")
        page.wait_for_timeout(300)
        banner.click()
    else:
        page.evaluate("openStatusFeedModal()")
    page.wait_for_selector("#statusFeedModal", state="visible", timeout=5_000)
    page.wait_for_timeout(900)


def capture_gifs(browser, stack, storage_state, version: str, *, is_docker: bool) -> None:
    DEMOS_DIR.mkdir(parents=True, exist_ok=True)
    scenarios = [
        ("usage_history_zoom.gif", _scenario_usage_history_zoom),
        ("sources_connection_test.gif", _scenario_sources_connection_test),
        ("alerting_workflow.gif", _scenario_alerting_workflow),
        ("backup_browser_and_status.gif", _scenario_backup_browser_and_status),
    ]
    for name, scenario in scenarios:
        print(f"recording {name}")
        webm = _record_scenario(browser, stack, storage_state, version, scenario, is_docker=is_docker)
        _ffmpeg_webm_to_gif(webm, DEMOS_DIR / name)
        with contextlib.suppress(FileNotFoundError):
            webm.unlink()
            shutil.rmtree(webm.parent, ignore_errors=True)


# ─── CLI ────────────────────────────────────────────────────────────────

def _parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--target", choices=["standalone", "docker"], default="standalone",
        help="Which stack to drive (standalone defaults to :5112, docker to :5113).",
    )
    parser.add_argument(
        "--headless", action="store_true", default=True,
        help="Run Chromium headless (default: True).",
    )
    parser.add_argument(
        "--only", choices=["screenshots", "gifs"], default=None,
        help="Only produce the chosen media type.",
    )
    return parser.parse_args()


def _start_stack(target: str):
    if target == "standalone":
        return start_demo_stack()
    return start_docker_demo(start_alerting=False)


def main() -> int:
    args = _parse_args()
    if shutil.which("ffmpeg") is None and args.only != "screenshots":
        print("ffmpeg not found in $PATH — pass --only screenshots or install ffmpeg.", file=sys.stderr)
        return 2

    stack = _start_stack(args.target)
    version = read_version()
    password = EPHEMERAL_PASSWORD if isinstance(stack, DemoStack) else stack.password
    storage_state = _bank_storage_state(stack.base_url, password)
    is_docker = args.target == "docker"
    t0 = time.time()
    try:
        with sync_playwright() as pw:
            # slow_mo pauses every Playwright action — the GIFs otherwise
            # flash by too quickly to see where the cursor lands. Screenshots
            # don't care about timing, so paying the cost everywhere is fine.
            browser = pw.chromium.launch(headless=args.headless, slow_mo=GIF_SLOW_MO_MS)
            try:
                if args.only in (None, "screenshots"):
                    ctx = _new_context(browser, stack, storage_state)
                    page = ctx.new_page()
                    _prepare_page(page, stack, version, is_docker=is_docker)
                    print(f"capturing screenshots → {SCREENSHOTS_DIR.relative_to(PROJECT_ROOT)}")
                    capture_screenshots(page, stack, password, args.target)
                    ctx.close()
                if args.only in (None, "gifs"):
                    print(f"capturing GIFs → {DEMOS_DIR.relative_to(PROJECT_ROOT)}")
                    capture_gifs(browser, stack, storage_state, version, is_docker=is_docker)
            finally:
                browser.close()
    finally:
        stack.stop()
    print(f"done in {time.time() - t0:.1f}s")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
