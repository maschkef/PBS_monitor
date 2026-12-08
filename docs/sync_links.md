# Technical Documentation: Push Sync Links (`sync_links`)

## Overview

Many Proxmox setups back up to a **local Proxmox Backup Server first** (Target 1) and then **push** those snapshots to a cloud datastore on `remote-backups.com` (Target 2) via a PBS *sync job* in `push` direction. Because PBS keeps the original `backup_time` of every pushed snapshot, both datastores look like they were created on the same schedule — even though the actual transfer to Target 2 happens later.

Without a link between the two sides the monitor cannot tell cascaded failures (one lost backup looks like two) apart from a genuine push failure, and it learns the same backup schedule for both sides, triggering `Missed Backup Window` false positives on the cloud side during the window between the local backup and the push.

**Push Sync Links** are a declarative map from `source_datastore_id` → `target_datastore_id`. The monitor uses them to:

- Suppress `Missed Backup Window` alerts on the cloud side for groups that are managed by an active link ("cascade suppression").
- Emit per-group `Push Sync Missed` / `Push Group Missing` alerts when a snapshot that exists on the source is not on the target after the configured push window + grace.
- Optionally correlate with a real PBS `/config/sync` job so the link can be seeded from PBS and so `Push Sync Failed` fires immediately when the last task status is not `OK`.

The evaluation engine is a pure, stateless module ([alerting/sync_links.py](../alerting/sync_links.py)). No file I/O, no HTTP — only stdlib plus [alerting/normalization.py](../alerting/normalization.py) and [alerting/schedule.py](../alerting/schedule.py).

## Configuration reference

Push links live under `sync_links: []` in `config.json`. One entry per source → target pair:

```jsonc
{
  "sync_links": [
    {
      "id": "home-to-cloud",
      "name": "Home PBS → remote-backups.com",
      "enabled": true,
      "source_datastore_id": "pbs:homelab:homelab-pbs",
      "source_namespace": "",
      "target_datastore_id": "6613a1f2e4b0c8a1d2e3f401",
      "target_namespace": "",
      "exclude_namespaces": ["local-only"],
      "max_depth": null,
      "sync_mode": "all",
      "transfer_last": null,
      "schedule": {
        "kind": "daily",
        "timezone": "Europe/Berlin",
        "daily_slots": [{"minute_of_day": 240}],
        "weekly_slots": [],
        "interval_minutes": null,
        "interval_anchor_minute": null
      },
      "source_settle_minutes": 20,
      "push_grace_minutes": 90,
      "group_filter": {
        "include": [],
        "exclude": []
      },
      "alert_on_missing_group": true,
      "remove_vanished": false,
      "pbs_sync_job_id": null,
      "created_at": "2026-12-06T20:00:00+00:00"
    }
  ]
}
```

| Field | Required | Default | Description |
|---|---|---|---|
| `id` | yes | — | Slug `^[a-z0-9][a-z0-9-]*$`, max 64 chars. Alert keys are built as `sync:<id>:missed:<group_key>` — the 64-char cap keeps the full key safely under the 512-char limit enforced by [webui/validators.py](../webui/validators.py). |
| `name` | no | `id` | Human-readable label shown in the UI. |
| `enabled` | no | `true` | Disabled links are persisted but never evaluated. |
| `source_datastore_id` | yes | — | The datastore that produces the push. Typically a PBS datastore (`pbs:<source_id>:<store>`). |
| `target_datastore_id` | yes | — | The datastore that receives the push. Typically a `remote-backups.com` cloud datastore (`_id`). |
| `source_namespace` / `target_namespace` | no | `""` | Prefix-mapping root. Default `"" → ""` is a 1:1 mapping of all namespaces. |
| `exclude_namespaces` | no | `[]` | List of namespaces under `source_namespace` that are **not** pushed (e.g. local-only staging). Matched on exact namespace *and* its sub-namespaces (`ns == ex or ns.startswith(ex + "/")`). |
| `max_depth` | no | `null` | Mirror of the PBS sync job field: optional `0..7` cap on how deep sub-namespaces are followed; `null` means unlimited. |
| `sync_mode` | no | `"all"` | `"all"` = every snapshot must be present on the target; `"latest"` = only the newest snapshot per group has to be present. |
| `transfer_last` | no | `null` | Mirror of PBS's `transfer-last`. When set to `N >= 1` the engine only requires the last `N` push-ready snapshots to be present. Implied `1` for `sync_mode = "latest"`. |
| `schedule` | yes | — | Push cadence. `kind` ∈ `{"daily", "weekly", "interval"}`. Evaluated in `ZoneInfo(schedule.timezone)`, or `schedule_learning.timezone` (falling back to the daemon host's local zone) when set to `"local"`. |
| `source_settle_minutes` | no | `0` | Minutes of grace added to each snapshot's `backup_time` before it counts as push-ready. Protects against race conditions when a backup starts right before the push slot. |
| `push_grace_minutes` | no | `90` | Expected max push runtime + buffer. A snapshot missing on the target becomes `Push Sync Missed` only after `T_push + push_grace_minutes`. |
| `group_filter.include` / `.exclude` | no | `[]` | PBS-style filter prefixes: `type:vm|ct|host`, `group:<type>/<id>`, `regex:<pattern>`. Empty `include` = every group is allowed; `exclude` wins over `include`. |
| `alert_on_missing_group` | no | `true` | When `false`, a group that exists on the source but has never appeared on the target does not fire `Push Group Missing` — useful for links where new groups are expected but not strictly required. |
| `remove_vanished` | no | `false` | Mirror of the PBS sync-job flag. When `true`, the engine excuses Target-side `Snapshots Unexpectedly Removed` alerts caused by mirrored deletions — see [Interaction with `Snapshots Unexpectedly Removed`](#interaction-with-snapshots-unexpectedly-removed). |
| `pbs_sync_job_id` | no | `null` | Optional reference to a PBS `/config/sync` job id. When set, the monitor fetches that job's task status and suppresses `Push Sync Missed` while it's still running, or raises `Push Sync Failed` on a bad last status. |
| `created_at` | auto | — | ISO 8601 timestamp set by the Web UI config writer the first time a link is saved. Used as the default evaluation baseline (`baseline_at`) so snapshots older than the link's creation never trigger alarms retroactively. |

### Validation rules

Enforced by `_validate_sync_links_payload()` in [webui/validators.py](../webui/validators.py):

- Unique slug IDs (`^[a-z0-9][a-z0-9-]*$`, max 64 chars).
- `source_datastore_id` / `target_datastore_id` non-empty. A link with the same source and target that also fully overlaps on namespace is rejected (self-loop).
- **Cycle detection** at the datastore-pair level (DFS / Kahn) — chains like `A → B → C` are allowed; `A → B → A` is not.
- `schedule` must be one of `daily` / `weekly` / `interval` with usable slot data (`interval_anchor_minute` 0–1439; timezone resolvable via `ZoneInfo` unless `"local"`).
- `exclude_namespaces` must be strings without leading/trailing `/`; `max_depth` either `null` or `0..7`.
- `source_settle_minutes >= 0`, `push_grace_minutes >= 1`.
- `sync_mode` ∈ `{"all", "latest"}`, `transfer_last` either `null` or `>= 1`.
- Every `regex:` filter entry is compiled with `re.compile` up front so bad patterns are rejected on save.

Normalization (defaults, type-coercion, trimming) happens in `normalize_sync_link()` / `normalize_sync_links()` ([alerting/normalization.py](../alerting/normalization.py)). Both the daemon's `load_config()` and the Web UI's `save_alerting_config()` normalise on every read/write so the on-disk shape stays canonical.

## Alert catalogue

Push links introduce three new alert titles. All of them have **base priority 4 (warning tier, default `4`)** and are subject to the standard cooldown / quiet-hours / per-alert-override / acknowledgement machinery.

| Title | Alert key | Fires when | Suggested response |
|---|---|---|---|
| `Push Sync Missed` | `sync:<link_id>:missed:<source_group_key>` | A snapshot on the source is **still absent** on the target after `T_push + push_grace_minutes` (or `T_due`, which the engine extends while the matching PBS task is running). | Check the PBS sync job log; verify network/target reachability. Resolves automatically when the snapshot appears on the target. |
| `Push Group Missing` | `sync:<link_id>:missing_group:<source_group_key>` | A group exists on the source and `alert_on_missing_group == true`, but the target has no record of that group at all after `T_due`. | A brand-new VM/CT was created on the source but has never been pushed. Confirm the sync job's include/exclude, then rerun. |
| `Push Sync Failed` | `sync:<link_id>:task_failed` | Phase 6: the link is bound to a `pbs_sync_job_id` and the last completed task reports a non-`OK` status. | Inspect the task UPID in PBS. Alert cleared on next cycle once a successful task has been observed. |

### Per-alert priority overrides

The three keys exposed under `notification_priorities.per_alert` (also available via the Web UI's Notifications tab) are:

- `push_sync_missed`
- `push_group_missing`
- `push_sync_failed`

Set to `1..5` to pin a priority, `"ignore"` to suppress entirely, or omit/`null` to fall back to the warning-tier default.

### Quiet hours

Base priority is `4`. With the default `quiet_hours.min_priority = 4` these alerts are **not** suppressed at night. If you want pure suppression during quiet hours, set the per-alert key to `3`, which sinks the resolved priority below the default minimum.

## Evaluation model

For every snapshot `s` on the source (with `backup_time >= baseline_at`):

1. `T_ready(s) = backup_time(s) + source_settle_minutes` — guards against the race where a push starts before a just-finished backup is fully durable.
2. `T_push(s)` = first scheduled push slot of the link `>= T_ready(s)`, computed via `compute_next_push_after()` in `ZoneInfo(schedule.timezone)` (DST-safe).
3. `T_due(s) = T_push(s) + push_grace_minutes`. In Phase 6 this is optionally extended when the bound PBS task is `running=true`, capped at `max(push_grace_minutes * 3, push_grace_minutes + 180)` so a wedged task can't suppress alerts forever.
4. The engine checks whether `backup_time(s)` is present in the target group's `observed_snapshots`:
   - `sync_mode == "all"`: every push-ready snapshot since `baseline_at` must be on the target (unless it was already pruned on the source before `T_push`).
   - `sync_mode == "latest"` / `transfer_last = N`: only the newest `N` push-ready snapshots per group have to be present after `T_due`.
5. Alert thresholds:
   - Missing but `now <= T_due(s)` → group status `pending_push`, **no alert**.
   - Missing and `now > T_due(s)` → group status `behind`, alert **`Push Sync Missed`**.
   - Group absent entirely on target, `now > T_due(oldest post-baseline snapshot)`, `alert_on_missing_group == true` → group status `missing_group`, alert **`Push Group Missing`**.
6. **Cascade suppression:** every target group that is covered by an enabled link is added to `managed_target_groups` and skipped by `evaluate_missed_backup_alerts()` on the target. If the local backup fails outright, only the source datastore alarms; the cloud stays quiet.

### Baseline (`baseline_at`)

A link's first evaluation seeds `baseline_at` from `created_at` (or `now` if the config lacks a timestamp). Snapshots older than `baseline_at` are **ignored** so adding a new link against a long-standing datastore never produces a one-shot alert storm. The baseline is persisted into `state["sync_links"][id].baseline_at` and only ever moves forward.

### Interaction with `Snapshots Unexpectedly Removed`

If the target has `remove_vanished == true` on its link, snapshots that were intentionally deleted on the source and then mirrored by PBS would otherwise look like unexpected drops on the target. `is_snapshot_removal_explained_by_sync_link()` ([alerting/sync_links.py](../alerting/sync_links.py)) returns `True` for those timestamps so the target-side `Snapshots Unexpectedly Removed` stays quiet.

The Web UI flags the combination `target.immutable_backup.enabled == true` **and** `remove_vanished == true` as a conflict — on an immutable target, removal is always a ruleset violation and the mirror deletion will fail.

## Persisted state

Each link's live state lives under `state["sync_links"][<id>]`:

```jsonc
{
  "sync_links": {
    "home-to-cloud": {
      "status": "ok",
      "status_reason": null,
      "evaluated_at": "2026-12-06T05:30:00+00:00",
      "baseline_at": "2026-12-06T20:00:00+00:00",
      "next_push_at": "2026-12-07T04:00:00+01:00",
      "cap_warnings": [],
      "pbs_task_status": null,
      "groups": {
        "[\"\",\"vm\",\"100\"]": {
          "target_group_key": "[\"\",\"vm\",\"100\"]",
          "source_namespace": "",
          "target_namespace": "",
          "backup_type": "vm",
          "backup_id": "100",
          "display_name": "vm/100",
          "status": "synced",
          "source_last_backup_at": "2026-12-06T02:00:00+00:00",
          "target_last_backup_at": "2026-12-06T02:00:00+00:00",
          "next_push_at": "2026-12-07T04:00:00+01:00",
          "due_at": null,
          "pending_backup_times": [],
          "missing_backup_times": []
        }
      }
    }
  }
}
```

### `status` values

| Value | Meaning |
|---|---|
| `ok` | All groups synced or pending within grace. |
| `pending` | At least one group is `pending_push` (missing but still inside the grace window). |
| `behind` | At least one group is `behind` or `missing_group` — alerts were emitted. |
| `paused_source_unavailable` | Source datastore vanished, failed to poll this cycle, or set `vanished_at` earlier. Engine emits **no** alerts for this link until recovery. |
| `paused_target_unavailable` | Target datastore vanished or failed to poll this cycle. |
| `broken_reference` | One of the configured datastore IDs is unknown to the monitor (typo, removed source, renamed datastore). Also emits no alerts. |
| `disabled` | `enabled == false`. Persisted but not evaluated. |

## Snapshot-cap considerations

The engine uses `observed_snapshots` (hard-capped at `observed_snapshot_history_max`, default `1000`) for the target-side lookup, so a datastore with aggressive daily churn is covered. The source side uses the same list filtered to snapshots up to `T_push(s)`.

When `sync_mode == "all"` and a source group's `backup_count` exceeds `schedule_learning.snapshot_retention_count` (default `50`), the link emits a `cap_warning` in `state["sync_links"][id].cap_warnings` and surfaces it on the target's dashboard card so the operator can raise the cap or switch to `sync_mode = "latest"`.

## PBS Sync API integration (Phase 6)

When a PBS source has `Datastore.Audit` + `Sys.Audit` (and often `Remote.Audit` — environment-specific; test with the monitor token), the adapter can additionally fetch:

- `GET /api2/json/config/sync` — the full list of configured sync jobs. Filtered to `sync-direction == "push"`. Used by the Web UI's **Import from PBS** assistant to pre-fill a new link.
- `GET /api2/json/nodes/{node}/tasks?typefilter=syncjob&store={store}` — matched by `worker_id` to tell "is it currently running?" and "what was the last status?". Used in `evaluate_sync_links(..., pbs_sync_runtime=...)` to:
  - **Defer** `Push Sync Missed` while the task is running (capped at `max(push_grace_minutes * 3, push_grace_minutes + 180)`).
  - **Emit `Push Sync Failed`** immediately when `last_status != "OK"`.

The declarative model works fully **without** these endpoints: a `401` / `403` / `404` or empty response is treated as a soft "not available" rather than an error, and the engine falls back to the schedule-only evaluation. Phase 7's documentation here is the only place that calls out the permission caveat; the code never gates core alerting on it.

## Status-feed interaction

Push-related alerts fire on the **target** datastore. The status-feed enrichment in [alerting/status_feed.py](../alerting/status_feed.py) is designed for `remote-backups.com`-hosted datastores and uses `status_feed.default_host` as the global fallback. To avoid attaching unrelated incidents to local-PBS-to-local-PBS push failures, `enrich_alert()` includes an explicit guard: if the alert's `datastore_id` starts with `pbs:` (or `source_type == "pbs"`), enrichment is skipped. `DATASTORE_ALERT_TITLES` is extended to include the three push titles so cloud targets still benefit from enrichment.

## Web UI

- **Settings → Push Links** — CRUD interface for `sync_links`. Fields match the configuration reference above; datastore dropdowns are populated from the currently-configured sources.
- **Settings → Notifications → Per-Alert Priority Overrides** — the three new keys appear alongside the existing ones.
- **Dashboard cards** — target datastores show a `Push ← <source>` badge and, for each managed group, a sync-status indicator (`Synced`, `Pending Push @ HH:MM`, `Behind`, `Missing on Target`) instead of a schedule-based "Next expected backup". The regular group-schedule editor is disabled on managed groups with a hint.
- **Source datastores** show a complementary `Push → <target>` badge.
- **Dry-Run** — the `/api/alerting/test/dry-run` endpoint evaluates sync links in the same 2-pass as the daemon and the dashboard, so the preview exactly matches live behaviour.

## Related

- [alerting/sync_links.py](../alerting/sync_links.py) — evaluation engine.
- [docs/alerting_monitor.md](alerting_monitor.md) — how `run_check()` integrates the 2-pass evaluation.
- [docs/pbs_source.md](pbs_source.md) — PBS source config + the optional `Remote.Audit` note.
- [docs/alerting_normalization.md](alerting_normalization.md) — `normalize_sync_link()` defaults + migration helpers.
- [tests/test_sync_links_config.py](../tests/test_sync_links_config.py), [tests/test_sync_links_engine.py](../tests/test_sync_links_engine.py), [tests/test_sync_links_monitor.py](../tests/test_sync_links_monitor.py), [tests/test_sync_links_webui.py](../tests/test_sync_links_webui.py), [tests/test_pbs_sync_jobs.py](../tests/test_pbs_sync_jobs.py) — unit & integration coverage.
