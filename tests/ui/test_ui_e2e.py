"""Playwright-driven UI/E2E coverage for the PBS Monitor dashboard.

Exercised via ``pytest -m ui --target standalone`` (default) or
``pytest -m ui --target docker``.  The fixtures in ``conftest.py`` take
care of provisioning the stack, pinning the clock on ``RUN_NOW`` and
stubbing the GitHub release-check so the dashboard is deterministic.
"""

from __future__ import annotations

import re

import pytest

from tests.qa.demo_data import (
    CLOUD_DS1_ID,
    CLOUD_DS1_NAME,
    CLOUD_DS2_ID,
    CLOUD_DS2_NAME,
    PBS_DATASTORE_ID,
)

pytestmark = pytest.mark.ui


# ─── Flow 1: login + multi-source dashboard ─────────────────────────────

def test_login_lands_on_multi_source_dashboard(logged_in_page, console_watcher):
    page = logged_in_page
    # Three datastores from the seed: prod cloud, offsite cloud, homelab pbs.
    assert page.locator(".ds-card").count() == 3

    for name in (CLOUD_DS1_NAME, CLOUD_DS2_NAME, "homelab-pbs"):
        page.get_by_text(name, exact=False).first.wait_for(state="visible", timeout=5_000)

    # Platform overview is collapsed by default; verify the fetch resolved by
    # inspecting the DOM children directly.
    assert page.locator("#platformStats .stat-card").count() >= 1
    # The offsite datastore is at ~83 % and has a verification failure in the
    # seed → either warning or critical tint depending on which rule bites first.
    assert (
        page.locator(".ds-card.health-warning").count()
        + page.locator(".ds-card.health-critical").count()
    ) >= 1
    console_watcher.assert_clean()


def test_source_badges_show_cloud_and_pbs(logged_in_page, console_watcher):
    page = logged_in_page
    # Icon-only badges — the PBS adapter emits ``source-badge-local`` to share
    # the "local/self-hosted" styling with any future non-remote source type.
    assert page.locator(".source-badge-cloud").count() >= 2  # prod + offsite
    assert page.locator(".source-badge-local").count() >= 1  # homelab PBS
    console_watcher.assert_clean()


# ─── Flow 2: theme toggle ───────────────────────────────────────────────

def test_theme_toggle_flips_light_and_dark(logged_in_page, console_watcher):
    page = logged_in_page
    html = page.locator("html")
    toggle = page.locator("button[onclick='toggleTheme()']")
    initial_classes = html.get_attribute("class") or ""

    toggle.click()
    page.wait_for_function(
        """(before) => {
            const now = document.documentElement.className;
            return now !== before && (now.includes('theme-light') || now.includes('theme-dark'));
        }""",
        arg=initial_classes,
        timeout=2_000,
    )
    second = html.get_attribute("class") or ""
    toggle.click()
    page.wait_for_function(
        "(before) => document.documentElement.className !== before",
        arg=second,
        timeout=2_000,
    )
    console_watcher.assert_clean()


# ─── Flow 3: backup browser ────────────────────────────────────────────

def test_backup_browser_shows_groups_and_verify_pills(logged_in_page, console_watcher):
    page = logged_in_page
    card = page.locator(f".ds-card:has-text('{CLOUD_DS1_NAME}')").first
    browse_btn = card.get_by_role("button", name=re.compile("Browse Backups", re.IGNORECASE))

    with page.expect_response(
        lambda r: f"/api/datastores/{CLOUD_DS1_ID}/backups" in r.url and r.ok,
        timeout=15_000,
    ):
        browse_btn.click()
    page.wait_for_selector(".browser-group", timeout=10_000)
    # Groups surface their size / last-backup pills by default.
    assert page.locator(".browser-pill").count() >= 1
    console_watcher.assert_clean()


# ─── Flow 4: usage-history chart ───────────────────────────────────────

def test_usage_history_chart_loads_and_toggles_legend(logged_in_page, console_watcher):
    page = logged_in_page
    card = page.locator(f".ds-card:has-text('{CLOUD_DS2_NAME}')").first
    usage_btn = card.get_by_role("button", name=re.compile("Show Usage History", re.IGNORECASE))

    with page.expect_response(
        lambda r: f"/api/datastores/{CLOUD_DS2_ID}/storage-history" in r.url and r.ok,
        timeout=20_000,
    ):
        usage_btn.click()
    page.wait_for_selector(".chart-wrap", timeout=10_000)

    legend = page.locator(".chart-legend-item").first
    legend.wait_for(state="visible", timeout=5_000)
    before = legend.get_attribute("class") or ""
    legend.click()
    page.wait_for_function(
        "(args) => document.querySelector('.chart-legend-item')?.className !== args",
        arg=before,
        timeout=2_000,
    )
    console_watcher.assert_clean()


# ─── Flow 5: alerting panel — acknowledge / unacknowledge ──────────────

def test_alerting_panel_acknowledge_cycle(logged_in_page, console_watcher, reset_demo_state):
    page = logged_in_page
    card = page.locator(f".ds-card:has-text('{CLOUD_DS2_NAME}')").first
    card.get_by_role("button", name=re.compile("Show Alerting", re.IGNORECASE)).click()

    unack = card.get_by_role("button", name=re.compile("Unacknowledge", re.IGNORECASE)).first
    unack.wait_for(state="visible", timeout=5_000)

    page.once("dialog", lambda d: d.accept())
    with page.expect_response(
        lambda r: "/api/alerting/unacknowledge-alarm" in r.url and r.request.method == "POST"
    ) as resp_info:
        unack.click()
    assert resp_info.value.ok
    console_watcher.assert_clean()


# ─── Flow 6: settings modal — all 9 tabs load, save round-trips ────────

SETTINGS_TABS = [
    "tab-notify", "tab-thresholds", "tab-quiet", "tab-learning",
    "tab-history", "tab-status-feed", "tab-sources", "tab-sync-links",
    "tab-cron", "tab-about",
]


def _open_settings(page):
    with page.expect_response(
        lambda r: r.url.endswith("/api/alerting/config") and r.request.method == "GET" and r.ok,
        timeout=15_000,
    ):
        page.locator("button[onclick=\"openModal('settingsModal')\"]").click()
    page.wait_for_selector("#settingsModal", state="visible")


def test_settings_all_tabs_render(logged_in_page, console_watcher):
    page = logged_in_page
    _open_settings(page)
    for tab in SETTINGS_TABS:
        page.locator(f"button[onclick^=\"switchTab('{tab}'\"]").click()
        page.wait_for_selector(f"#{tab}.tab-panel.active", state="visible", timeout=2_000)
    console_watcher.assert_clean()


def test_push_links_tab_renders_seeded_link(logged_in_page, console_watcher):
    """The seed's ``homelab-to-prod`` sync-link entry must render in the editor
    list and the preview endpoint must respond with its runtime status."""
    page = logged_in_page
    _open_settings(page)
    with page.expect_response(
        lambda r: r.url.endswith("/api/alerting/sync-links/preview")
        and r.request.method == "GET"
        and r.ok,
        timeout=10_000,
    ):
        page.locator("button[onclick^=\"switchTab('tab-sync-links'\"]").click()
    page.wait_for_selector("#tab-sync-links.tab-panel.active", state="visible", timeout=2_000)
    # One seeded link → one editor row rendered and the empty-state hidden.
    page.wait_for_selector("#syncLinksList .sync-link-editor", timeout=5_000)
    empty = page.locator("#syncLinksEmpty")
    assert empty.evaluate("el => el.style.display") == "none"
    # Overview table surfaces the link's status pill.
    page.wait_for_selector("#syncLinksOverview .sync-link-overview-table", timeout=5_000)
    assert page.locator("#syncLinksOverview .sync-status-pill").count() >= 1
    console_watcher.assert_clean()


def test_settings_save_round_trip(logged_in_page, console_watcher, reset_demo_state):
    page = logged_in_page
    _open_settings(page)
    page.locator("button[onclick^=\"switchTab('tab-thresholds'\"]").click()
    warn_input = page.locator("#cfg-thr-warn")
    warn_input.wait_for(state="visible")
    warn_input.fill("77")

    with page.expect_response(
        lambda r: r.url.endswith("/api/alerting/config") and r.request.method == "POST"
    ) as resp_info:
        page.locator("#saveConfigBtn").click()
    assert resp_info.value.status == 200
    console_watcher.assert_clean()


# ─── Flow 7: dry-run + source connection test ─────────────────────────

def test_dry_run_invokes_endpoint(logged_in_page, console_watcher):
    page = logged_in_page
    page.locator("button[onclick='openTestModal()']").click()
    page.wait_for_selector("#testModal", state="visible")
    with page.expect_response(
        lambda r: r.url.endswith("/api/alerting/test/dry-run") and r.request.method == "POST"
    ) as resp_info:
        page.locator("button[onclick='runDryTest()']").click()
    assert resp_info.value.status == 200
    console_watcher.assert_clean()


def test_source_connection_test_invokes_endpoint(logged_in_page, console_watcher):
    page = logged_in_page
    _open_settings(page)
    page.locator("button[onclick^=\"switchTab('tab-sources'\"]").click()
    page.wait_for_selector("#tab-sources.tab-panel.active", state="visible")

    test_btn = page.locator("#tab-sources").get_by_role("button", name=re.compile("Test", re.IGNORECASE)).first
    test_btn.wait_for(state="visible", timeout=5_000)
    with page.expect_response(
        lambda r: r.url.endswith("/api/alerting/test/source") and r.request.method == "POST"
    ) as resp_info:
        test_btn.click()
    assert resp_info.value.status == 200
    console_watcher.assert_clean()


# ─── Flow 8: notification log — open, delete, re-open ──────────────────

def test_notification_log_modal_lists_and_deletes_entry(logged_in_page, console_watcher, reset_demo_state):
    page = logged_in_page
    with page.expect_response(
        lambda r: r.url.endswith("/api/alerting/notification-log") and r.request.method == "GET" and r.ok,
    ) as resp_info:
        page.locator("button[onclick='openLogModal()']").click()
    assert resp_info.value.ok
    page.wait_for_selector("#logModal", state="visible")
    rows = page.locator("#logModalTable tr")
    rows.first.wait_for(state="visible", timeout=5_000)
    assert rows.count() >= 1

    delete_btn = page.locator("#logModalTable button[onclick^='deleteLogEntry']").first
    page.once("dialog", lambda d: d.accept())
    with page.expect_response(
        lambda r: "/api/alerting/notification-log/entry" in r.url and r.request.method == "DELETE"
    ) as resp_info:
        delete_btn.click()
    assert resp_info.value.ok
    console_watcher.assert_clean()


# ─── Flow 9: status feed modal + host filter ───────────────────────────

def test_status_feed_modal_renders_and_toggles_filter(logged_in_page, console_watcher):
    page = logged_in_page
    with page.expect_response(
        lambda r: "/api/status/feed" in r.url and r.ok, timeout=15_000,
    ):
        page.evaluate("openStatusFeedModal()")
    page.wait_for_selector("#statusFeedModal", state="visible")
    page.wait_for_selector("#statusFeedBody *", timeout=5_000)

    filter_cb = page.locator("#statusFeedFilterMine")
    filter_cb.check()
    filter_cb.uncheck()
    console_watcher.assert_clean()


# ─── Flow 10: PBS datastore is visible & browsable ──────────────────────

def test_pbs_datastore_backup_browser_opens(logged_in_page, console_watcher):
    page = logged_in_page
    card = page.locator(".ds-card:has-text('homelab-pbs')").first
    browse_btn = card.get_by_role("button", name=re.compile("Browse Backups", re.IGNORECASE))

    with page.expect_response(
        lambda r: PBS_DATASTORE_ID in r.url and "/backups" in r.url and r.ok,
        timeout=15_000,
    ):
        browse_btn.click()
    page.wait_for_selector(".browser-group", timeout=10_000)
    console_watcher.assert_clean()
