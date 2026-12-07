"""Input validation and secret-redaction helpers for the PBS Monitor Web UI.

All functions here are pure (no Flask context required) and raise ``ValueError``
on invalid input so callers can return a clean 400 response.
"""

import re
from urllib.parse import urlparse
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

# Sentinel returned to the browser instead of actual secret values.
# The frontend must submit this exact string back for the server to recognise
# that the user did not change the secret (i.e., preserve the stored value).
_TOKEN_SENTINEL = "***CONFIGURED***"

# HH:MM — strict: hours 00-23, minutes 00-59
_TIME_RE = re.compile(r"^([01]\d|2[0-3]):[0-5]\d$")

# Max lengths for free-text string fields in the alerting config payload.
_CONFIG_STR_MAX: dict[str, int] = {
    "ntfy_url": 2048,
    "ntfy_topic": 256,
    "ntfy_token": 512,
    "heartbeat_url": 2048,
    "heartbeat_fail_url": 2048,
}

# Max lengths for string fields in the group-rule payload.
_RULE_STR_MAX: dict[str, int] = {
    "datastore_id": 128,
    "namespace": 128,
    "backup_type": 32,
    "backup_id": 256,
    "display_name": 256,
    "timezone": 64,
}


def _validate_ntfy_url(url: str, allow_private: bool = True) -> None:
    """Raise ValueError if url is not a valid http/https endpoint."""
    try:
        parsed = urlparse(url)
    except ValueError:
        raise ValueError("Invalid ntfy URL.")
    if parsed.scheme not in ("http", "https"):
        raise ValueError("ntfy URL must use http or https.")
    hostname = parsed.hostname
    if not hostname:
        raise ValueError("ntfy URL must contain a hostname.")


def _redact_config(cfg: dict, ntfy_token_override: str = "") -> dict:
    """Return a copy of cfg safe for browser consumption.

    Secrets are replaced with a sentinel so the frontend can distinguish
    'token is configured' from 'token is empty' without the actual value
    ever leaving the server.

    Pass ``ntfy_token_override`` when an env-var token takes precedence over
    the value stored in config.json (e.g. the ``NTFY_TOKEN`` env var).
    """
    redacted = dict(cfg)
    effective_token = ntfy_token_override or redacted.get("ntfy_token", "")
    redacted["ntfy_token_set"] = bool(effective_token)
    if effective_token:
        redacted["ntfy_token"] = _TOKEN_SENTINEL
    return redacted


def _validate_config_payload(payload: dict, coerce_int_fn) -> None:
    """Validate a user-supplied alerting config payload.

    Raises ValueError with a human-readable message for any invalid field so
    the route can return a 400 response without writing anything to disk.

    ``coerce_int_fn`` is passed in to avoid a hard import of alerting.monitor
    from this module (keeps the dependency explicit at the call site).
    """
    for key, maxlen in _CONFIG_STR_MAX.items():
        if key in payload:
            val = payload[key]
            if not isinstance(val, str):
                raise ValueError(f"{key} must be a string.")
            if len(val) > maxlen:
                raise ValueError(f"{key} must not exceed {maxlen} characters.")
            if key in ("ntfy_url", "heartbeat_url", "heartbeat_fail_url") and val:
                _validate_ntfy_url(val)

    if "alert_cooldown_minutes" in payload:
        v = coerce_int_fn(payload["alert_cooldown_minutes"])
        if v is None or v < 0:
            raise ValueError("alert_cooldown_minutes must be a non-negative integer.")

    if "daemon_interval_seconds" in payload:
        v = coerce_int_fn(payload["daemon_interval_seconds"])
        if v is None or v < 60:
            raise ValueError("daemon_interval_seconds must be at least 60.")

    if "thresholds" in payload:
        if not isinstance(payload["thresholds"], dict):
            raise ValueError("thresholds must be an object.")
        thr = payload["thresholds"]
        for k in ("storage_warn_percent", "storage_crit_percent"):
            if k in thr:
                v = coerce_int_fn(thr[k])
                if v is None or not (1 <= v <= 100):
                    raise ValueError(f"thresholds.{k} must be between 1 and 100.")
        for k in ("gc_max_age_hours", "verification_max_age_days"):
            if k in thr:
                v = coerce_int_fn(thr[k])
                if v is None or v <= 0:
                    raise ValueError(f"thresholds.{k} must be a positive integer.")
        if "replication_stale_multiplier" in thr:
            raw = thr["replication_stale_multiplier"]
            try:
                v = float(raw)
            except (TypeError, ValueError):
                raise ValueError("thresholds.replication_stale_multiplier must be a number > 1.0.")
            if v <= 1.0:
                raise ValueError("thresholds.replication_stale_multiplier must be a number > 1.0.")
        if "replication_stale_grace_minutes" in thr:
            v = coerce_int_fn(thr["replication_stale_grace_minutes"])
            if v is None or v < 0:
                raise ValueError(
                    "thresholds.replication_stale_grace_minutes must be a non-negative integer."
                )

    if "quiet_hours" in payload:
        if not isinstance(payload["quiet_hours"], dict):
            raise ValueError("quiet_hours must be an object.")
        qh = payload["quiet_hours"]
        for time_key in ("start", "end"):
            if time_key in qh and (not isinstance(qh[time_key], str) or not _TIME_RE.match(qh[time_key])):
                raise ValueError(f"quiet_hours.{time_key} must be in HH:MM format (00:00–23:59).")
        if "min_priority" in qh:
            v = coerce_int_fn(qh["min_priority"])
            if v is None or not (1 <= v <= 5):
                raise ValueError("quiet_hours.min_priority must be between 1 and 5.")

    if "schedule_learning" in payload:
        if not isinstance(payload["schedule_learning"], dict):
            raise ValueError("schedule_learning must be an object.")
        sl = payload["schedule_learning"]
        if "timezone" in sl and (not isinstance(sl["timezone"], str) or len(sl["timezone"]) > 64):
            raise ValueError("schedule_learning.timezone must be a string of at most 64 characters.")
        for int_key in ("history_window_days", "min_occurrences", "time_tolerance_minutes",
                        "due_grace_minutes", "stale_after_days", "snapshot_retention_count",
                        "observed_snapshot_history_max"):
            if int_key in sl:
                v = coerce_int_fn(sl[int_key])
                if v is None or v <= 0:
                    raise ValueError(f"schedule_learning.{int_key} must be a positive integer.")

    if "storage_history" in payload:
        if not isinstance(payload["storage_history"], dict):
            raise ValueError("storage_history must be an object.")
        sh = payload["storage_history"]
        for int_key in ("raw_retention_days", "hourly_retention_days", "sixhour_retention_days"):
            if int_key in sh:
                v = coerce_int_fn(sh[int_key])
                if v is None or v <= 0:
                    raise ValueError(f"storage_history.{int_key} must be a positive integer.")
        if "daily_retention_days" in sh:
            raw = sh["daily_retention_days"]
            if raw is not None and raw != "":
                v = coerce_int_fn(raw)
                if v is None or v <= 0:
                    raise ValueError(
                        "storage_history.daily_retention_days must be a positive integer or null."
                    )
        if "min_sample_interval_seconds" in sh:
            v = coerce_int_fn(sh["min_sample_interval_seconds"])
            if v is None or v < 60:
                raise ValueError("storage_history.min_sample_interval_seconds must be at least 60.")
        if "rescale_history_max_entries" in sh:
            v = coerce_int_fn(sh["rescale_history_max_entries"])
            if v is None or v <= 0:
                raise ValueError(
                    "storage_history.rescale_history_max_entries must be a positive integer."
                )

    if "status_feed" in payload:
        if not isinstance(payload["status_feed"], dict):
            raise ValueError("status_feed must be an object.")
        sf = payload["status_feed"]
        if "enabled" in sf and not isinstance(sf["enabled"], bool):
            raise ValueError("status_feed.enabled must be a boolean.")
        if "url" in sf:
            if not isinstance(sf["url"], str) or len(sf["url"]) > 2048:
                raise ValueError("status_feed.url must be a string of at most 2048 characters.")
            if sf["url"] and not sf["url"].startswith(("http://", "https://")):
                raise ValueError("status_feed.url must start with http:// or https://.")
        for int_key, lo, hi in (
            ("cache_minutes", 1, 1440),
            ("lookback_minutes", 5, 10080),
        ):
            if int_key in sf:
                v = coerce_int_fn(sf[int_key])
                if v is None or not (lo <= v <= hi):
                    raise ValueError(f"status_feed.{int_key} must be between {lo} and {hi}.")
        if "default_host" in sf:
            dh = sf["default_host"]
            if not isinstance(dh, str) or len(dh) > 253:
                raise ValueError(
                    "status_feed.default_host must be a string of at most 253 characters.",
                )

    if "host_overrides" in payload:
        if not isinstance(payload["host_overrides"], list):
            raise ValueError("host_overrides must be a list.")
        seen: set[tuple[str, str]] = set()
        for idx, entry in enumerate(payload["host_overrides"]):
            if not isinstance(entry, dict):
                # ValueError on purpose: the route maps it to a 400 response.
                raise ValueError(f"host_overrides[{idx}] must be an object.")  # noqa: TRY004
            ds_id = entry.get("datastore_id")
            if not isinstance(ds_id, str) or not ds_id.strip() or len(ds_id) > 128:
                raise ValueError(
                    f"host_overrides[{idx}].datastore_id must be a non-empty string "
                    f"of at most 128 characters.",
                )
            ns = entry.get("namespace", "")
            if not isinstance(ns, str) or len(ns) > 128:
                raise ValueError(
                    f"host_overrides[{idx}].namespace must be a string of at most 128 characters.",
                )
            host = entry.get("host", "")
            if not isinstance(host, str) or not host.strip() or len(host) > 253:
                raise ValueError(
                    f"host_overrides[{idx}].host must be a non-empty hostname "
                    f"of at most 253 characters.",
                )
            dedup_key = (ds_id.strip(), ns.strip())
            if dedup_key in seen:
                raise ValueError(
                    f"host_overrides contains duplicate entry for datastore '{ds_id}' "
                    f"and namespace '{ns}'.",
                )
            seen.add(dedup_key)

    if "notification_priorities" in payload:
        if not isinstance(payload["notification_priorities"], dict):
            raise ValueError("notification_priorities must be an object.")
        np_ = payload["notification_priorities"]
        for sev in ("warning", "critical"):
            if sev in np_:
                v = coerce_int_fn(np_[sev])
                if v is None or not (1 <= v <= 5):
                    raise ValueError(f"notification_priorities.{sev} must be between 1 and 5.")
        if "per_alert" in np_:
            if not isinstance(np_["per_alert"], dict):
                raise ValueError("notification_priorities.per_alert must be an object.")
            for type_key, val in np_["per_alert"].items():
                if not isinstance(type_key, str) or len(type_key) > 64:
                    raise ValueError("notification_priorities.per_alert keys must be strings of at most 64 characters.")
                if val is not None and val != "ignore":
                    v = coerce_int_fn(val)
                    if v is None or not (1 <= v <= 5):
                        raise ValueError(f"notification_priorities.per_alert.{type_key} must be between 1 and 5, 'ignore', or null.")


# ── Source configuration validation ───────────────────────────────────────────

def _validate_source_url(url: str, field: str) -> None:
    """Raise ValueError if *url* is not a valid http(s) endpoint."""
    try:
        parsed = urlparse(url)
    except ValueError as exc:
        raise ValueError(f"{field} is not a valid URL.") from exc
    if parsed.scheme not in ("http", "https"):
        raise ValueError(f"{field} must use http:// or https://.")
    if not parsed.hostname:
        raise ValueError(f"{field} must contain a hostname.")
    if parsed.username is not None or parsed.password is not None:
        raise ValueError(f"{field} must not contain credentials.")


def _validate_env_var_name(name: str, field: str) -> None:
    """Raise ValueError if *name* is not a valid POSIX-style env-var name."""
    if not isinstance(name, str):
        raise ValueError(f"{field} must be a string.")  # noqa: TRY004
    if not name:
        raise ValueError(f"{field} must be a non-empty string.")
    if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", name):
        raise ValueError(
            f"{field} must be a valid environment variable name "
            f"(letters, digits, underscores; may not start with a digit)."
        )


def _validate_sources_payload(sources, *, legacy_api_base: str | None = None) -> list:
    """Validate and normalise a user-supplied ``sources`` list.

    Uses the shared ``validate_source_entries`` validator for identity/type
    checks, then applies WebUI-specific rules: strict URL validation, trimming,
    non-blank env-var names, and an explicit allow-list of persisted fields so
    that secret values never accidentally reach ``config.json``.
    """
    from alerting.sources.registry import validate_source_entries

    validated = validate_source_entries(sources, legacy_api_base=legacy_api_base)

    normalised: list = []
    for idx, entry in enumerate(validated):
        stype = entry["type"]
        sid = entry["id"].strip()

        if stype == "remote_backups":
            api_base = entry["api_base"].strip()
            _validate_source_url(api_base, f"sources[{idx}].api_base")
            api_key_env = entry.get("api_key_env", "API_KEY").strip()
            _validate_env_var_name(api_key_env, f"sources[{idx}].api_key_env")
            normalised.append({
                "id": sid,
                "type": "remote_backups",
                "api_base": api_base,
                "api_key_env": api_key_env,
            })
        elif stype == "pbs":
            base_url = entry["base_url"].strip()
            _validate_source_url(base_url, f"sources[{idx}].base_url")
            node = entry["node"].strip() or "localhost"
            if "." in node or "://" in node or "/" in node:
                raise ValueError(
                    f"sources[{idx}].node must be a short hostname, not an "
                    f"FQDN or URL."
                )
            token_env = entry["token_env"].strip()
            _validate_env_var_name(token_env, f"sources[{idx}].token_env")
            verify_tls = bool(entry.get("verify_tls", True))
            fingerprint = entry.get("fingerprint")
            if fingerprint is not None:
                fingerprint = fingerprint.strip()
                if not fingerprint:
                    fingerprint = None
            if not verify_tls and not fingerprint:
                raise ValueError(
                    f"sources[{idx}]: verify_tls=false requires fingerprint pinning."
                )
            datastores = [ds.strip() for ds in entry.get("datastores", []) if ds.strip()]
            if "datastores" in entry and any(
                not isinstance(ds, str) or not ds.strip() for ds in entry["datastores"]
            ):
                raise ValueError(
                    f"sources[{idx}].datastores must be a list of non-empty strings."
                )

            out = {
                "id": sid,
                "type": "pbs",
                "base_url": base_url,
                "node": node,
                "token_env": token_env,
                "verify_tls": verify_tls,
                "datastores": datastores,
            }
            label = entry.get("label")
            if isinstance(label, str) and label.strip():
                out["label"] = label.strip()
            if fingerprint:
                out["fingerprint"] = fingerprint
            tz = entry.get("timezone")
            if isinstance(tz, str) and tz.strip():
                tz_value = tz.strip()
                if len(tz_value) > 64:
                    raise ValueError(
                        f"sources[{idx}].timezone must not exceed 64 "
                        f"characters."
                    )
                if tz_value != "local":
                    try:
                        ZoneInfo(tz_value)
                    except (ZoneInfoNotFoundError, ValueError) as exc:
                        raise ValueError(
                            f"sources[{idx}].timezone is not a valid IANA "
                            f"zone: {tz_value!r}"
                        ) from exc
                out["timezone"] = tz_value
            normalised.append(out)

    return normalised


# ── Push sync-link configuration validation ──────────────────────────────────

_SYNC_LINK_ID_PATTERN = re.compile(r"^[a-z0-9][a-z0-9-]*$")
_SYNC_LINK_ID_MAX_LEN = 64
_SYNC_LINK_NAME_MAX_LEN = 256
_SYNC_LINK_NAMESPACE_MAX_LEN = 128
_SYNC_LINK_DATASTORE_ID_MAX_LEN = 128
_SYNC_LINK_SYNC_MODES = ("all", "latest")
_SYNC_LINK_SCHEDULE_KINDS = ("daily", "weekly", "interval")
_SYNC_LINK_GROUP_FILTER_PREFIXES = ("type:", "group:", "regex:")
_SYNC_LINK_GROUP_FILTER_TYPES = ("vm", "ct", "host")
_SYNC_LINK_GROUP_FILTER_MAX_LEN = 256
_SYNC_LINK_MAX_DEPTH_MAX = 7
_SYNC_LINK_PBS_JOB_ID_MAX_LEN = 128
_SYNC_LINK_CREATED_AT_MAX_LEN = 40


def _validate_sync_link_namespace(ns: str, field: str) -> str:
    """Validate a sync-link namespace; returns the trimmed, slash-stripped value."""
    if not isinstance(ns, str):
        raise ValueError(f"{field} must be a string.")  # noqa: TRY004
    if len(ns) > _SYNC_LINK_NAMESPACE_MAX_LEN:
        raise ValueError(
            f"{field} must not exceed {_SYNC_LINK_NAMESPACE_MAX_LEN} characters.",
        )
    if ns and (ns.startswith("/") or ns.endswith("/")):
        raise ValueError(f"{field} must not start or end with '/'.")
    return ns


def _validate_sync_link_group_filter_item(item, field: str) -> None:
    """Validate one entry of group_filter.include / group_filter.exclude."""
    if not isinstance(item, str):
        raise ValueError(f"{field} entries must be strings.")  # noqa: TRY004
    if not item:
        raise ValueError(f"{field} entries must be non-empty strings.")
    if len(item) > _SYNC_LINK_GROUP_FILTER_MAX_LEN:
        raise ValueError(
            f"{field} entry exceeds "
            f"{_SYNC_LINK_GROUP_FILTER_MAX_LEN} characters.",
        )
    if item.startswith("type:"):
        value = item[len("type:"):]
        if value not in _SYNC_LINK_GROUP_FILTER_TYPES:
            raise ValueError(
                f"{field} 'type:' entries must be one of "
                f"{list(_SYNC_LINK_GROUP_FILTER_TYPES)}.",
            )
    elif item.startswith("group:"):
        value = item[len("group:"):]
        if not value:
            raise ValueError(f"{field} 'group:' entries must not be empty.")
    elif item.startswith("regex:"):
        pattern = item[len("regex:"):]
        if not pattern:
            raise ValueError(f"{field} 'regex:' entries must not be empty.")
        try:
            re.compile(pattern)
        except re.error as exc:
            raise ValueError(
                f"{field} invalid regex: {exc}",
            ) from exc
    else:
        raise ValueError(
            f"{field} entries must start with 'type:', 'group:', or 'regex:'.",
        )


def _validate_sync_link_schedule(schedule, field_prefix: str, coerce_int_fn) -> None:
    """Validate the schedule block of a push sync-link."""
    if not isinstance(schedule, dict):
        raise ValueError(f"{field_prefix} must be an object.")  # noqa: TRY004

    kind = schedule.get("kind")
    if kind not in _SYNC_LINK_SCHEDULE_KINDS:
        raise ValueError(
            f"{field_prefix}.kind must be one of "
            f"{list(_SYNC_LINK_SCHEDULE_KINDS)}.",
        )

    timezone = schedule.get("timezone", "local")
    if not isinstance(timezone, str) or not timezone:
        raise ValueError(f"{field_prefix}.timezone must be a non-empty string.")
    if len(timezone) > 64:
        raise ValueError(f"{field_prefix}.timezone must not exceed 64 characters.")
    if timezone != "local":
        try:
            ZoneInfo(timezone)
        except (ZoneInfoNotFoundError, ValueError) as exc:
            raise ValueError(
                f"{field_prefix}.timezone is not a valid IANA zone: {timezone!r}",
            ) from exc

    if kind == "daily":
        slots = schedule.get("daily_slots")
        if not isinstance(slots, list) or not slots:
            raise ValueError(
                f"{field_prefix}.daily_slots must be a non-empty list "
                f"when kind='daily'.",
            )
        for i, slot in enumerate(slots):
            if not isinstance(slot, dict):
                raise ValueError(  # noqa: TRY004
                    f"{field_prefix}.daily_slots[{i}] must be an object.",
                )
            mod = coerce_int_fn(slot.get("minute_of_day"))
            if mod is None or not (0 <= mod <= 1439):
                raise ValueError(
                    f"{field_prefix}.daily_slots[{i}].minute_of_day "
                    f"must be between 0 and 1439.",
                )
    elif kind == "weekly":
        slots = schedule.get("weekly_slots")
        if not isinstance(slots, list) or not slots:
            raise ValueError(
                f"{field_prefix}.weekly_slots must be a non-empty list "
                f"when kind='weekly'.",
            )
        for i, slot in enumerate(slots):
            if not isinstance(slot, dict):
                raise ValueError(  # noqa: TRY004
                    f"{field_prefix}.weekly_slots[{i}] must be an object.",
                )
            weekday = coerce_int_fn(slot.get("weekday"))
            if weekday is None or not (0 <= weekday <= 6):
                raise ValueError(
                    f"{field_prefix}.weekly_slots[{i}].weekday "
                    f"must be between 0 (Mon) and 6 (Sun).",
                )
            mod = coerce_int_fn(slot.get("minute_of_day"))
            if mod is None or not (0 <= mod <= 1439):
                raise ValueError(
                    f"{field_prefix}.weekly_slots[{i}].minute_of_day "
                    f"must be between 0 and 1439.",
                )
    elif kind == "interval":
        im = coerce_int_fn(schedule.get("interval_minutes"))
        if im is None or im <= 0:
            raise ValueError(
                f"{field_prefix}.interval_minutes must be a positive integer "
                f"when kind='interval'.",
            )
        anchor = schedule.get("interval_anchor_minute")
        if anchor is not None and anchor != "":
            v = coerce_int_fn(anchor)
            if v is None or not (0 <= v <= 1439):
                raise ValueError(
                    f"{field_prefix}.interval_anchor_minute must be between 0 and 1439.",
                )


def _detect_sync_link_cycle(edges: list[tuple[str, str]]) -> None:
    """Raise ValueError if the directed datastore→datastore graph has a cycle."""
    adjacency: dict[str, list[str]] = {}
    nodes: set[str] = set()
    for src, dst in edges:
        adjacency.setdefault(src, []).append(dst)
        nodes.add(src)
        nodes.add(dst)

    WHITE, GREY, BLACK = 0, 1, 2
    color = dict.fromkeys(nodes, WHITE)

    def dfs(node: str, stack: list[str]) -> None:
        color[node] = GREY
        stack.append(node)
        for neighbour in adjacency.get(node, []):
            if color.get(neighbour, WHITE) == GREY:
                cycle = stack[stack.index(neighbour):] + [neighbour]
                raise ValueError(
                    f"sync_links form a cycle at datastore level: "
                    f"{' -> '.join(cycle)}",
                )
            if color.get(neighbour, WHITE) == WHITE:
                dfs(neighbour, stack)
        stack.pop()
        color[node] = BLACK

    for node in nodes:
        if color[node] == WHITE:
            dfs(node, [])


def _validate_sync_links_payload(sync_links, coerce_int_fn) -> list[dict]:
    """Validate a user-supplied ``sync_links`` list.

    Raises ``ValueError`` with a human-readable message for any invalid field.
    Returns a canonicalised list of entries suitable for persisting straight
    to ``config.json`` (identity-preserving: same field order, trimmed values).
    """
    if sync_links is None:
        return []
    if not isinstance(sync_links, list):
        raise ValueError("sync_links must be a list.")  # noqa: TRY004

    validated: list[dict] = []
    seen_ids: set[str] = set()
    cycle_edges: list[tuple[str, str]] = []

    for idx, raw in enumerate(sync_links):
        prefix = f"sync_links[{idx}]"
        if not isinstance(raw, dict):
            raise ValueError(f"{prefix} must be an object.")  # noqa: TRY004

        link_id = raw.get("id")
        if not isinstance(link_id, str) or not link_id.strip():
            raise ValueError(f"{prefix}.id must be a non-empty string.")
        link_id = link_id.strip()
        if len(link_id) > _SYNC_LINK_ID_MAX_LEN:
            raise ValueError(
                f"{prefix}.id must not exceed {_SYNC_LINK_ID_MAX_LEN} characters.",
            )
        if not _SYNC_LINK_ID_PATTERN.match(link_id):
            raise ValueError(
                f"{prefix}.id must match "
                f"{_SYNC_LINK_ID_PATTERN.pattern!r} (got {link_id!r}).",
            )
        if link_id in seen_ids:
            raise ValueError(
                f"{prefix}.id duplicates an earlier entry ({link_id!r}).",
            )
        seen_ids.add(link_id)

        name = raw.get("name", link_id)
        if not isinstance(name, str):
            raise ValueError(f"{prefix}.name must be a string.")  # noqa: TRY004
        name = name.strip() or link_id
        if len(name) > _SYNC_LINK_NAME_MAX_LEN:
            raise ValueError(
                f"{prefix}.name must not exceed {_SYNC_LINK_NAME_MAX_LEN} characters.",
            )

        for key in ("source_datastore_id", "target_datastore_id"):
            val = raw.get(key)
            if not isinstance(val, str) or not val.strip():
                raise ValueError(f"{prefix}.{key} must be a non-empty string.")
            if len(val) > _SYNC_LINK_DATASTORE_ID_MAX_LEN:
                raise ValueError(
                    f"{prefix}.{key} must not exceed "
                    f"{_SYNC_LINK_DATASTORE_ID_MAX_LEN} characters.",
                )

        source_ds = raw["source_datastore_id"].strip()
        target_ds = raw["target_datastore_id"].strip()

        source_ns = _validate_sync_link_namespace(
            raw.get("source_namespace", ""), f"{prefix}.source_namespace",
        )
        target_ns = _validate_sync_link_namespace(
            raw.get("target_namespace", ""), f"{prefix}.target_namespace",
        )

        if source_ds == target_ds and source_ns == target_ns:
            raise ValueError(
                f"{prefix} points source and target at the same datastore + namespace "
                f"({source_ds!r}, ns={source_ns!r}).",
            )

        exclude_ns = raw.get("exclude_namespaces", [])
        if not isinstance(exclude_ns, list):
            raise ValueError(f"{prefix}.exclude_namespaces must be a list.")  # noqa: TRY004
        for i, ns in enumerate(exclude_ns):
            _validate_sync_link_namespace(
                ns, f"{prefix}.exclude_namespaces[{i}]",
            )

        if "max_depth" in raw and raw["max_depth"] is not None:
            md = coerce_int_fn(raw["max_depth"])
            if md is None or not (0 <= md <= _SYNC_LINK_MAX_DEPTH_MAX):
                raise ValueError(
                    f"{prefix}.max_depth must be null or an integer between "
                    f"0 and {_SYNC_LINK_MAX_DEPTH_MAX}.",
                )

        sync_mode = raw.get("sync_mode", "all")
        if sync_mode not in _SYNC_LINK_SYNC_MODES:
            raise ValueError(
                f"{prefix}.sync_mode must be one of {list(_SYNC_LINK_SYNC_MODES)}.",
            )

        if "transfer_last" in raw and raw["transfer_last"] is not None:
            tl = coerce_int_fn(raw["transfer_last"])
            if tl is None or tl < 1:
                raise ValueError(
                    f"{prefix}.transfer_last must be null or a positive integer.",
                )

        settle = coerce_int_fn(raw.get("source_settle_minutes", 0))
        if settle is None or settle < 0:
            raise ValueError(
                f"{prefix}.source_settle_minutes must be a non-negative integer.",
            )

        grace = coerce_int_fn(raw.get("push_grace_minutes", 90))
        if grace is None or grace < 1:
            raise ValueError(
                f"{prefix}.push_grace_minutes must be a positive integer.",
            )

        schedule = raw.get("schedule")
        _validate_sync_link_schedule(schedule, f"{prefix}.schedule", coerce_int_fn)

        group_filter = raw.get("group_filter", {"include": [], "exclude": []})
        if not isinstance(group_filter, dict):
            raise ValueError(f"{prefix}.group_filter must be an object.")  # noqa: TRY004
        for bucket in ("include", "exclude"):
            values = group_filter.get(bucket, [])
            if not isinstance(values, list):
                raise ValueError(  # noqa: TRY004
                    f"{prefix}.group_filter.{bucket} must be a list.",
                )
            for i, item in enumerate(values):
                _validate_sync_link_group_filter_item(
                    item, f"{prefix}.group_filter.{bucket}[{i}]",
                )

        alert_on_missing = raw.get("alert_on_missing_group", True)
        if not isinstance(alert_on_missing, bool):
            raise ValueError(  # noqa: TRY004
                f"{prefix}.alert_on_missing_group must be a boolean.",
            )

        remove_vanished = raw.get("remove_vanished", False)
        if not isinstance(remove_vanished, bool):
            raise ValueError(  # noqa: TRY004
                f"{prefix}.remove_vanished must be a boolean.",
            )

        enabled = raw.get("enabled", True)
        if not isinstance(enabled, bool):
            raise ValueError(f"{prefix}.enabled must be a boolean.")  # noqa: TRY004

        pbs_job_id = raw.get("pbs_sync_job_id")
        if pbs_job_id is not None:
            if not isinstance(pbs_job_id, str):
                raise ValueError(
                    f"{prefix}.pbs_sync_job_id must be a string or null.",
                )
            if len(pbs_job_id) > _SYNC_LINK_PBS_JOB_ID_MAX_LEN:
                raise ValueError(
                    f"{prefix}.pbs_sync_job_id must not exceed "
                    f"{_SYNC_LINK_PBS_JOB_ID_MAX_LEN} characters.",
                )
            pbs_job_id = pbs_job_id.strip() or None

        created_at = raw.get("created_at")
        if created_at is not None and created_at != "":
            if not isinstance(created_at, str):
                raise ValueError(
                    f"{prefix}.created_at must be an ISO 8601 string.",
                )
            if len(created_at) > _SYNC_LINK_CREATED_AT_MAX_LEN:
                raise ValueError(
                    f"{prefix}.created_at must not exceed "
                    f"{_SYNC_LINK_CREATED_AT_MAX_LEN} characters.",
                )

        # Collapse namespaces for cycle detection to the datastore level.
        # Same-datastore entries with disjoint namespaces are legal rewrites
        # (the overlapping-namespace case is rejected above), so only cross-
        # datastore edges feed the DAG check.
        if source_ds != target_ds:
            cycle_edges.append((source_ds, target_ds))

        validated.append({
            "id": link_id,
            "name": name,
            "enabled": enabled,
            "source_datastore_id": source_ds,
            "source_namespace": source_ns,
            "target_datastore_id": target_ds,
            "target_namespace": target_ns,
            "exclude_namespaces": [ns.strip().strip("/") for ns in exclude_ns],
            "max_depth": raw.get("max_depth") if raw.get("max_depth") is None
            else coerce_int_fn(raw["max_depth"]),
            "sync_mode": sync_mode,
            "transfer_last": raw.get("transfer_last") if raw.get("transfer_last") is None
            else coerce_int_fn(raw["transfer_last"]),
            "schedule": schedule,
            "source_settle_minutes": settle,
            "push_grace_minutes": grace,
            "group_filter": {
                "include": list(group_filter.get("include", [])),
                "exclude": list(group_filter.get("exclude", [])),
            },
            "alert_on_missing_group": alert_on_missing,
            "remove_vanished": remove_vanished,
            "pbs_sync_job_id": pbs_job_id,
            "created_at": created_at if created_at else None,
        })

    _detect_sync_link_cycle(cycle_edges)
    return validated


def _validate_group_rule_payload(payload: dict) -> None:
    """Validate a user-supplied group-rule payload.

    Raises ValueError with a human-readable message for any invalid field.
    """
    for key, maxlen in _RULE_STR_MAX.items():
        val = payload.get(key)
        if val is not None:
            if not isinstance(val, str):
                raise ValueError(f"{key} must be a string.")
            if len(val) > maxlen:
                raise ValueError(f"{key} must not exceed {maxlen} characters.")


def _validate_ignore_group_payload(payload: dict) -> None:
    """Validate a user-supplied ignore/unignore-group payload.

    Raises ValueError with a human-readable message for any invalid field.
    Reuses _RULE_STR_MAX limits for the overlapping fields (timezone is not
    applicable and is skipped).
    """
    from datetime import datetime

    for key, maxlen in _RULE_STR_MAX.items():
        if key == "timezone":
            continue
        val = payload.get(key)
        if val is not None:
            if not isinstance(val, str):
                raise ValueError(f"{key} must be a string.")
            if len(val) > maxlen:
                raise ValueError(f"{key} must not exceed {maxlen} characters.")

    expires_at = payload.get("expires_at")
    if expires_at is not None and expires_at != "":
        if not isinstance(expires_at, str):
            raise ValueError("expires_at must be a string.")
        if len(expires_at) > 40:
            raise ValueError("expires_at must not exceed 40 characters.")
        try:
            datetime.fromisoformat(expires_at)
        except ValueError:
            raise ValueError("expires_at must be a valid ISO 8601 timestamp.")


# Max lengths for free-text string fields in the acknowledge-alarm payload.
_ACK_STR_MAX: dict[str, int] = {
    "alert_key": 512,
    "note": 512,
    "title": 256,
}


def _validate_acknowledge_payload(payload: dict) -> None:
    """Validate a user-supplied acknowledge-alarm payload.

    Payload shape:
      - ``alert_key`` (required, non-empty string).
      - exactly one of ``expires_at`` (ISO 8601, future) or ``until_resolved`` (true).
      - optional ``note``, ``title`` (strings, length-capped).

    Raises ``ValueError`` with a human-readable message on any invalid field.
    """
    from datetime import datetime

    alert_key = payload.get("alert_key")
    if not isinstance(alert_key, str) or not alert_key.strip():
        raise ValueError("alert_key must be a non-empty string.")
    if len(alert_key) > _ACK_STR_MAX["alert_key"]:
        raise ValueError(
            f"alert_key must not exceed {_ACK_STR_MAX['alert_key']} characters.",
        )

    for key in ("note", "title"):
        val = payload.get(key)
        if val is None:
            continue
        if not isinstance(val, str):
            raise ValueError(f"{key} must be a string.")  # noqa: TRY004
        if len(val) > _ACK_STR_MAX[key]:
            raise ValueError(f"{key} must not exceed {_ACK_STR_MAX[key]} characters.")

    until_resolved = bool(payload.get("until_resolved"))
    expires_at = payload.get("expires_at")
    has_expires_at = expires_at is not None and expires_at != ""

    if until_resolved and has_expires_at:
        raise ValueError("Set either expires_at or until_resolved, not both.")
    if not until_resolved and not has_expires_at:
        raise ValueError("Either expires_at or until_resolved=true is required.")

    if has_expires_at:
        if not isinstance(expires_at, str):
            raise ValueError("expires_at must be a string.")
        if len(expires_at) > 40:
            raise ValueError("expires_at must not exceed 40 characters.")
        try:
            datetime.fromisoformat(expires_at)
        except ValueError:
            raise ValueError("expires_at must be a valid ISO 8601 timestamp.")
