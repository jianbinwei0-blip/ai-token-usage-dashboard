from __future__ import annotations

import datetime as dt
from pathlib import Path
from typing import Any


Snapshot = dict[str, Any]


HEALTH_COLORS = {
    "ok": "#7EE787",
    "partial": "#F2CC60",
    "stale": "#F2A65A",
    "error": "#FF7B72",
}

AI_COLOR = "#58A6FF"
SCOPE_COLOR = "#A5D6FF"
MUTED_COLOR = "#8B949E"
TODAY_VALUE_COLOR = "#E6EDF3"
RANGE_VALUE_COLOR = "#79C0FF"
COST_OK_COLOR = "#7EE787"
UNAVAILABLE_COLOR = "#F2CC60"
CHATGPT_COLOR = "#7EE787"
QUOTA_GOOD_COLOR = "#7EE787"
QUOTA_WARNING_COLOR = "#F2CC60"
QUOTA_CRITICAL_COLOR = "#FF7B72"
WEEKLY_QUOTA_SECONDS = 7 * 86_400


def _to_utc(now: dt.datetime | None) -> dt.datetime:
    reference = now or dt.datetime.now(dt.timezone.utc)
    if reference.tzinfo is None:
        return reference.replace(tzinfo=dt.timezone.utc)
    return reference.astimezone(dt.timezone.utc)


def parse_iso_datetime(value: str | None) -> dt.datetime | None:
    if not value:
        return None
    text = str(value).strip()
    if not text:
        return None
    if text.endswith("Z"):
        text = f"{text[:-1]}+00:00"
    try:
        parsed = dt.datetime.fromisoformat(text)
    except ValueError:
        return None
    if parsed.tzinfo is None:
        return parsed.replace(tzinfo=dt.timezone.utc)
    return parsed.astimezone(dt.timezone.utc)


def parse_iso_date(value: str | None, fallback: dt.date) -> dt.date:
    if not value:
        return fallback
    try:
        return dt.date.fromisoformat(str(value))
    except ValueError:
        return fallback


def range_label_for_preset(preset: str) -> str:
    return {
        "wtd": "Week to Date",
        "mtd": "Month to Date",
        "ytd": "Year to Date",
        "last7": "Past 7 Days",
        "last30": "Past 30 Days",
        "last90": "Past 90 Days",
        "all": "All Available",
    }.get(preset, "Selected Range")


def range_short_for_preset(preset: str) -> str:
    return {
        "wtd": "WTD",
        "mtd": "MTD",
        "ytd": "YTD",
        "last7": "7D",
        "last30": "30D",
        "last90": "90D",
        "all": "ALL",
    }.get(preset, "RNG")


def compute_range_dates(
    preset: str,
    today: dt.date,
    rows: list[dict[str, Any]],
) -> tuple[dt.date, dt.date, str]:
    end_date = today
    if preset == "wtd":
        start_date = today - dt.timedelta(days=today.isoweekday() - 1)
    elif preset == "mtd":
        start_date = today.replace(day=1)
    elif preset == "ytd":
        start_date = dt.date(today.year, 1, 1)
    elif preset == "last7":
        start_date = today - dt.timedelta(days=6)
    elif preset == "last30":
        start_date = today - dt.timedelta(days=29)
    elif preset == "last90":
        start_date = today - dt.timedelta(days=89)
    elif preset == "all":
        dated_rows = [parse_iso_date(row.get("date"), today) for row in rows]
        start_date = min(dated_rows) if dated_rows else today
    else:
        start_date = today.replace(day=1)
        preset = "mtd"
    return start_date, end_date, range_label_for_preset(preset)


def available_providers(dataset_payload: dict[str, Any]) -> list[str]:
    provider_flags = dataset_payload.get("providers_available") or {}
    return [
        provider
        for provider in ("codex", "claude", "pi", "dsh")
        if bool(provider_flags.get(provider))
    ]


def filter_pricing_warnings(
    pricing_metadata: dict[str, Any],
    scope: str,
    providers_payload: dict[str, Any],
    start_date: dt.date,
    end_date: dt.date,
) -> list[dict[str, Any]]:
    warnings = pricing_metadata.get("warnings")
    if not isinstance(warnings, list):
        return []

    scoped_warnings = []
    for warning in warnings:
        if not isinstance(warning, dict):
            continue
        provider = str(warning.get("provider") or "").strip().lower()
        if scope != "combined" and provider != scope:
            continue
        provider_payload = providers_payload.get(provider) or {}
        rows = provider_payload.get("rows") if isinstance(provider_payload, dict) else []
        if not isinstance(rows, list):
            continue
        for row in rows:
            row_date = parse_iso_date(row.get("date"), end_date)
            if not (start_date <= row_date <= end_date) or bool(row.get("cost_complete", True)):
                continue
            breakdown_rows = row.get("breakdown_rows")
            # Older datasets may lack model breakdowns; the dated row still proves
            # that this provider has incomplete pricing in the selected range.
            if not breakdown_rows or any(
                bucket.get("model") == warning.get("model") and not bool(bucket.get("cost_complete", True))
                for bucket in breakdown_rows
            ):
                scoped_warnings.append(warning)
                break
    return scoped_warnings


def summary_for_rows(rows: list[dict[str, Any]], start_date: dt.date, end_date: dt.date) -> dict[str, Any]:
    today_tokens = 0
    today_input_tokens = 0
    today_output_tokens = 0
    today_cached_tokens = 0
    range_tokens = 0
    range_input_tokens = 0
    range_output_tokens = 0
    range_cached_tokens = 0
    range_cost_usd = 0.0
    pricing_complete = True
    from .investigation import empty_cost_sources, merge_cost_sources
    cost_sources = empty_cost_sources()

    for row in rows:
        row_date = parse_iso_date(row.get("date"), end_date)
        input_tokens = int(row.get("input_tokens") or 0)
        output_tokens = int(row.get("output_tokens") or 0)
        cached_tokens = int(row.get("cached_tokens") or 0)
        total_tokens = int(row.get("total_tokens") or 0)
        if row_date == end_date:
            today_tokens += total_tokens
            today_input_tokens += input_tokens
            today_output_tokens += output_tokens
            today_cached_tokens += cached_tokens
        if not (start_date <= row_date <= end_date):
            continue
        range_tokens += total_tokens
        range_input_tokens += input_tokens
        range_output_tokens += output_tokens
        range_cached_tokens += cached_tokens
        range_cost_usd += float(row.get("total_cost_usd") or 0.0)
        pricing_complete = pricing_complete and bool(row.get("cost_complete", True))
        sources = row.get("cost_sources")
        if isinstance(sources, dict):
            merge_cost_sources(cost_sources, sources)
        else:
            source = "rate_card" if bool(row.get("cost_complete", True)) else "unpriced"
            cost_sources[source]["total_tokens"] += total_tokens
            cost_sources[source]["total_cost_usd"] += float(row.get("total_cost_usd") or 0)

    return {
        "today_tokens": today_tokens,
        "today_input_tokens": today_input_tokens,
        "today_output_tokens": today_output_tokens,
        "today_cached_tokens": today_cached_tokens,
        "range_tokens": range_tokens,
        "range_input_tokens": range_input_tokens,
        "range_output_tokens": range_output_tokens,
        "range_cached_tokens": range_cached_tokens,
        "range_cost_usd": round(range_cost_usd, 9),
        "pricing_complete": pricing_complete,
        "cost_sources": cost_sources,
    }


def cost_explanation(snapshot: dict) -> str:
    quality = snapshot.get("quality") or {}
    sources = quality.get("cost_sources")
    if not isinstance(sources, dict):
        return "Cost source coverage unavailable; refresh the canonical collector."
    labels = {"native": "Native-reported", "rate_card": "rate-card-derived", "unpriced": "unpriced"}
    parts = [f"{labels[key]} {int((sources.get(key) or {}).get('total_tokens') or 0):,} tokens" for key in labels]
    version = str(quality.get("pricing_version") or "unavailable")
    window = snapshot.get("range") or {}
    scope = str(snapshot.get("scope") or "combined")
    return f"{scope}, {window.get('from', '?')} to {window.get('to', '?')}: " + "; ".join(parts) + f". Rate card {version}. Last collection {snapshot.get('generated_at') or 'unavailable'}. Estimated usage valuation, not an invoice or extra subscription charge."


def build_tmux_status_snapshot(
    dataset_payload: dict[str, Any],
    timings_ms: dict[str, Any] | None = None,
    *,
    scope: str = "combined",
    range_preset: str = "mtd",
    now: dt.datetime | None = None,
    base_health: str = "ok",
) -> Snapshot:
    generated_at_text = str(dataset_payload.get("generated_at") or "")
    generated_at = parse_iso_datetime(generated_at_text) or _to_utc(now)
    local_reference = now or dt.datetime.now().astimezone()
    today = generated_at.astimezone(local_reference.tzinfo).date() if local_reference.tzinfo else generated_at.astimezone().date()

    providers_payload = dataset_payload.get("providers") or {}
    if scope not in {"combined", "codex", "claude", "pi", "dsh"}:
        scope = "combined"

    provider_rows = providers_payload.get(scope) or {}
    rows = provider_rows.get("rows") if isinstance(provider_rows, dict) else []
    if not isinstance(rows, list):
        rows = []

    start_date, end_date, range_label = compute_range_dates(range_preset, today, rows)
    summary = summary_for_rows(rows, start_date, end_date)

    pricing_metadata = dataset_payload.get("pricing") or {}
    warnings = filter_pricing_warnings(pricing_metadata, scope, providers_payload, start_date, end_date)
    warning_count = len(warnings)
    pricing_complete = bool(summary["pricing_complete"]) and warning_count == 0

    health = base_health if base_health in {"ok", "partial", "stale", "error"} else "error"
    if health not in {"error", "stale"} and (not pricing_complete or warning_count):
        health = "partial"
    elif health not in {"error", "stale"}:
        health = "ok"

    snapshot: Snapshot = {
        "version": 3,
        "generated_at": generated_at.isoformat(),
        "health": health,
        "scope": scope,
        "providers": available_providers(dataset_payload),
        "range": {
            "mode": "preset",
            "preset": range_preset,
            "label": range_label,
            "from": start_date.isoformat(),
            "to": end_date.isoformat(),
        },
        "metrics": {
            "today_tokens": int(summary["today_tokens"]),
            "today_input_tokens": int(summary["today_input_tokens"]),
            "today_output_tokens": int(summary["today_output_tokens"]),
            "today_cached_tokens": int(summary["today_cached_tokens"]),
            "range_tokens": int(summary["range_tokens"]),
            "range_input_tokens": int(summary["range_input_tokens"]),
            "range_output_tokens": int(summary["range_output_tokens"]),
            "range_cached_tokens": int(summary["range_cached_tokens"]),
            "range_cost_usd": float(summary["range_cost_usd"]),
            "recalc_ms": float((timings_ms or {}).get("total") or 0.0),
        },
        "quality": {
            "pricing_complete": pricing_complete,
            "warning_count": warning_count,
            "pricing_source": str(pricing_metadata.get("source") or "unavailable"),
            "pricing_version": str(pricing_metadata.get("version") or ""),
            "cost_sources": summary["cost_sources"],
            "history_warnings": list((dataset_payload.get("history") or {}).get("warnings") or []),
        },
    }
    return snapshot


def format_tokens_short(value: int | float) -> str:
    amount = float(value or 0)
    sign = "-" if amount < 0 else ""
    amount = abs(amount)
    if amount < 1_000:
        return f"{sign}{int(round(amount))}"

    thresholds = (
        (1_000_000_000, "B"),
        (1_000_000, "M"),
        (1_000, "K"),
    )
    for threshold, suffix in thresholds:
        if amount >= threshold:
            scaled = amount / threshold
            precision = 2 if scaled < 10 and suffix == "B" else 1
            text = f"{scaled:.{precision}f}".rstrip("0").rstrip(".")
            return f"{sign}{text}{suffix}"
    return f"{sign}{int(round(amount))}"


def format_usd_short(value: int | float | None) -> str:
    if value is None:
        return "cost?"
    amount = float(value)
    sign = "-" if amount < 0 else ""
    amount = abs(amount)
    if amount < 1_000:
        rounded = int(round(amount))
        return f"{sign}${rounded}"
    if amount < 1_000_000:
        text = f"{amount / 1_000:.1f}".rstrip("0").rstrip(".")
        return f"{sign}${text}k"
    text = f"{amount / 1_000_000:.2f}".rstrip("0").rstrip(".")
    return f"{sign}${text}M"


def format_recalc_short(value: int | float | None) -> str:
    if value is None:
        return "--"
    amount = float(value)
    if amount < 1000:
        return f"{int(round(amount))}ms"
    return f"{amount / 1000:.1f}".rstrip("0").rstrip(".") + "s"


def _coerce_generated_datetime(generated_at: str | dt.datetime | None) -> dt.datetime | None:
    if isinstance(generated_at, dt.datetime):
        return generated_at.astimezone(dt.timezone.utc) if generated_at.tzinfo else generated_at.replace(tzinfo=dt.timezone.utc)
    return parse_iso_datetime(generated_at)


def format_age_short(generated_at: str | dt.datetime | None, now: dt.datetime | None = None) -> str:
    reference = _to_utc(now)
    generated = _coerce_generated_datetime(generated_at)
    if generated is None:
        return "--"

    seconds = max(0, int(round((reference - generated).total_seconds())))
    if seconds < 30:
        return "now"
    if seconds < 3600:
        return f"{seconds // 60}m"
    if seconds < 86400:
        return f"{seconds // 3600}h"
    return f"{seconds // 86400}d"


def format_refresh_time(generated_at: str | dt.datetime | None, now: dt.datetime | None = None) -> str:
    reference = now or dt.datetime.now().astimezone()
    generated = _coerce_generated_datetime(generated_at)
    if generated is None:
        return "--:--"
    local_generated = generated.astimezone(reference.tzinfo) if reference.tzinfo else generated.astimezone()
    return local_generated.strftime("%H:%M")


def next_refresh_boundary(
    moment: str | dt.datetime | None,
    *,
    interval_minutes: int = 5,
    now: dt.datetime | None = None,
) -> dt.datetime | None:
    reference = now or dt.datetime.now().astimezone()
    generated = _coerce_generated_datetime(moment)
    if generated is None:
        return None
    local_generated = generated.astimezone(reference.tzinfo) if reference.tzinfo else generated.astimezone()
    bucket_minute = (local_generated.minute // interval_minutes) * interval_minutes
    bucket_start = local_generated.replace(minute=bucket_minute, second=0, microsecond=0)
    next_boundary = bucket_start + dt.timedelta(minutes=interval_minutes)
    return next_boundary


def format_next_refresh_time(
    generated_at: str | dt.datetime | None,
    *,
    interval_minutes: int = 5,
    now: dt.datetime | None = None,
) -> str:
    next_boundary = next_refresh_boundary(generated_at, interval_minutes=interval_minutes, now=now)
    if next_boundary is None:
        return "--:--"
    return next_boundary.strftime("%H:%M")


def effective_health(
    snapshot: Snapshot,
    now: dt.datetime | None = None,
    *,
    refresh_interval_minutes: int = 5,
    grace_seconds: int = 30,
) -> str:
    base = str(snapshot.get("health") or "error").strip().lower()
    if base == "error":
        return "error"
    if base == "partial":
        return "partial"
    if base == "stale":
        return "stale"

    generated = parse_iso_datetime(str(snapshot.get("generated_at") or ""))
    if generated is None:
        return "error"
    age_seconds = (_to_utc(now) - generated).total_seconds()
    stale_after_seconds = max(60, refresh_interval_minutes * 60 + grace_seconds)
    if age_seconds > stale_after_seconds:
        return "stale"
    return "ok"


def tmux_style(text: str, *, fg: str | None = None, bg: str | None = None, bold: bool = False) -> str:
    parts: list[str] = []
    if fg:
        parts.append(f"fg={fg}")
    if bg:
        parts.append(f"bg={bg}")
    if bold:
        parts.append("bold")
    if not parts:
        return text
    return f"#[{','.join(parts)}]{text}#[default]"


def format_chatgpt_plan(plan: Any) -> str:
    normalized = str(plan or "").strip().lower()
    labels = {
        "free": "Free",
        "go": "Go",
        "plus": "Plus",
        "pro": "Pro",
        "prolite": "Pro Lite",
        "team": "Team",
        "self_serve_business_usage_based": "Business",
        "business": "Business",
        "enterprise_cbp_usage_based": "Enterprise",
        "enterprise": "Enterprise",
        "edu": "Edu",
    }
    if normalized in labels:
        return labels[normalized]
    if not normalized or normalized == "unknown":
        return ""
    return " ".join(part.capitalize() for part in normalized.replace("-", "_").split("_") if part)


def subscription_effective_state(
    subscription: Any,
    now: dt.datetime | None = None,
    *,
    stale_minutes: int = 15,
) -> str:
    if not isinstance(subscription, dict):
        return "not_applicable"
    if str(subscription.get("account_type") or "").strip().lower() != "chatgpt":
        return "not_applicable"

    state = str(subscription.get("state") or "unavailable").strip().lower()
    if state == "not_applicable":
        return state
    if state not in {"ok", "stale", "unavailable"}:
        return "unavailable"
    if state != "ok":
        return state

    fetched_at = parse_iso_datetime(str(subscription.get("fetched_at") or ""))
    if fetched_at is None:
        return "stale"
    if (_to_utc(now) - fetched_at).total_seconds() > max(60, stale_minutes * 60):
        return "stale"
    return "ok"


def format_quota_reset_time(
    resets_at: Any,
    now: dt.datetime | None = None,
    *,
    compact: bool = False,
) -> str:
    """Format a quota reset as a floor-to-minute relative countdown.

    ``compact`` remains accepted for callers of the previous absolute-time formatter; relative
    countdowns already use the same compact representation at every status width.
    """
    try:
        reset_epoch = int(resets_at)
    except (TypeError, ValueError, OverflowError):
        return ""
    if reset_epoch <= 0:
        return ""

    reference = _to_utc(now)
    try:
        reset = dt.datetime.fromtimestamp(reset_epoch, tz=dt.timezone.utc)
    except (OSError, OverflowError, ValueError):
        return ""

    remaining_minutes = int((reset - reference).total_seconds() // 60)
    if remaining_minutes <= 0:
        return "now"

    return format_signed_minutes(remaining_minutes)


def format_signed_minutes(minutes: int) -> str:
    """Omit zero-value units and prefix only a negative duration."""
    days, within_day = divmod(abs(minutes), 1_440)
    hours, within_hour = divmod(within_day, 60)
    parts = [f"{value}{unit}" for value, unit in ((days, "d"), (hours, "h"), (within_hour, "m")) if value]
    return ("-" if minutes < 0 else "") + (" ".join(parts) or "0m")


def canonical_weekly_window(subscription: Any) -> dict | None:
    """Select the general Codex weekly allowance, never a named limit or a shorter window."""
    if not isinstance(subscription, dict) or not isinstance(subscription.get("limits"), list):
        return None
    for limit in subscription["limits"]:
        if isinstance(limit, dict) and str(limit.get("id") or "").strip().lower() == "codex":
            for slot in ("secondary", "primary"):
                window = limit.get(slot)
                if isinstance(window, dict) and window.get("window_duration_minutes") == 10_080:
                    return window
    return None


def weekly_window_usage(remaining: int, seconds_left: int) -> tuple[int, int]:
    """Elapsed seconds and used quota points if this window started at full quota."""
    return WEEKLY_QUOTA_SECONDS - seconds_left, 100 - remaining


def project_quota_outlook_minutes(remaining: int, elapsed: int, used: int, seconds_left: int) -> int | None:
    if remaining <= 0 or elapsed <= 0 or used <= 0 or seconds_left <= 0:
        return None
    # (remaining / burn rate) - (time until reset), evaluated at the last reading.
    # Integer arithmetic floors the magnitude to minutes without rounding artifacts.
    difference = remaining * elapsed - seconds_left * used
    minutes = abs(difference) // (60 * used)
    return -minutes if difference < 0 else minutes


def weekly_quota_view(subscription: Any, now: dt.datetime | None = None) -> dict:
    """Redacted display data shared by the web route and bundled Island bridge."""
    reference = _to_utc(now)
    state = subscription_effective_state(subscription, reference)
    if state == "not_applicable" and isinstance(subscription, dict) and subscription.get("state") == "unavailable":
        state = "unavailable"
    view = dict(state=state, remaining_percent=None, resets_at=None, reset=None,
                outlook_state="unavailable", outlook_minutes=None, outlook=None, daily_budget_percent=None)
    if state not in {"ok", "stale"}:
        return view
    window = canonical_weekly_window(subscription)
    if window is None:
        return view
    remaining = _quota_remaining(window)
    view["remaining_percent"] = remaining
    fetched = parse_iso_datetime(subscription.get("fetched_at"))
    if state == "stale" or fetched is None or fetched > reference:
        view["state"] = "stale"
        return view
    reset = window.get("resets_at")
    if type(reset) is not int:
        return view
    seconds_left = reset - reference.timestamp()
    # Keep a plausible elapsed reset distinguishable from an inactive window.
    if reset <= 0 or seconds_left > WEEKLY_QUOTA_SECONDS:
        return view
    view["resets_at"] = reset
    if seconds_left <= 0:
        return view
    view["reset"] = format_quota_reset_time(reset, reference)
    if remaining is None or remaining == 0 or window.get("inferred"):
        return view
    if seconds_left >= 86_400:
        view["daily_budget_percent"] = remaining * 86_400 / seconds_left
    minutes = subscription.get("weekly_outlook_minutes")
    if type(minutes) is int:
        view.update(outlook_state="ready", outlook_minutes=minutes, outlook=format_signed_minutes(minutes))
        return view

    estimate = subscription.get("weekly_outlook_estimate_minutes")
    if (type(estimate) is not int and type(window.get("remaining_percent")) is int
            and 0 < remaining < 100 and not subscription.get("weekly_quota_replenished")):
        # Bootstrap from used quota and the known start of the weekly window.
        # This also works on a fresh cached snapshot without waiting for a lookup.
        seconds_at_reading = reset - int(fetched.timestamp())
        elapsed, used = weekly_window_usage(remaining, seconds_at_reading)
        estimate = project_quota_outlook_minutes(remaining, elapsed, used, seconds_at_reading)
    if type(estimate) is int:
        view.update(outlook_state="provisional", outlook_minutes=estimate, outlook=format_signed_minutes(estimate))
    else:
        view["outlook_state"] = "no_pace"
    return view


def _quota_window_labels(duration_minutes: Any, kind: str) -> tuple[str, str]:
    try:
        minutes = int(duration_minutes)
    except (TypeError, ValueError, OverflowError):
        minutes = 0
    if minutes == 10_080:
        return "Weekly", "7d"
    if minutes > 0 and minutes % 1_440 == 0:
        label = f"{minutes // 1_440}d"
        return label, label
    if minutes > 0 and minutes % 60 == 0:
        label = f"{minutes // 60}h"
        return label, label
    if minutes > 0:
        label = f"{minutes}m"
        return label, label
    return ("Usage", "U") if kind == "primary" else ("Secondary", "S")


def _quota_remaining(window: Any) -> int | None:
    if not isinstance(window, dict):
        return None
    try:
        return max(0, min(100, int(window.get("remaining_percent"))))
    except (TypeError, ValueError, OverflowError):
        return None


def _quota_color(remaining: int, *, stale: bool, reached: bool) -> str:
    if stale:
        return HEALTH_COLORS["stale"]
    if reached or remaining <= 20:
        return QUOTA_CRITICAL_COLOR
    if remaining <= 50:
        return QUOTA_WARNING_COLOR
    return QUOTA_GOOD_COLOR


def _short_limit_name(value: Any) -> str:
    text = str(value or "").strip().replace("_", "-")
    parts = [part for part in text.split("-") if part]
    candidate = parts[-1] if parts else text
    if not candidate:
        return "Model"
    if candidate.islower():
        candidate = candidate.capitalize()
    return candidate[:12]


def _quota_segment(
    window: dict[str, Any],
    kind: str,
    *,
    now: dt.datetime | None,
    stale: bool,
    reached: bool,
    prefix: str = "",
    compact: bool,
    include_reset: bool,
) -> tuple[str, str] | None:
    remaining = _quota_remaining(window)
    if remaining is None:
        return None
    full_label, compact_label = _quota_window_labels(window.get("window_duration_minutes"), kind)
    label = compact_label if compact else full_label
    if prefix:
        label = f"{prefix} {label}"
    reset_countdown = format_quota_reset_time(window.get("resets_at"), now)
    remaining_text = f"{remaining}%" if compact else f"{remaining}% left"
    if reached:
        remaining_text += "!"
    plain = f"{label} {remaining_text}"
    if include_reset and reset_countdown:
        plain += f" ↻{reset_countdown}"

    color = _quota_color(remaining, stale=stale, reached=reached)
    styled = tmux_style(label, fg=MUTED_COLOR) + " " + tmux_style(remaining_text, fg=color, bold=True)
    if include_reset and reset_countdown:
        styled += tmux_style(" ↻", fg=MUTED_COLOR) + tmux_style(reset_countdown, fg=RANGE_VALUE_COLOR)
    return plain, styled


def _subscription_render_segments(
    subscription: Any,
    now: dt.datetime | None,
) -> dict[str, list[tuple[str, str]]]:
    empty = {"full": [], "compact": [], "short": [], "minimum": [], "quota": []}
    state = subscription_effective_state(subscription, now)
    if state == "not_applicable" or not isinstance(subscription, dict):
        return empty

    stale = state == "stale"
    plan = format_chatgpt_plan(subscription.get("plan"))
    plan_plain = "GPT" + (f" {plan}" if plan else "") + (" stale" if stale else "")
    plan_color = HEALTH_COLORS["stale"] if stale else CHATGPT_COLOR
    plan_styled = tmux_style("GPT", fg=CHATGPT_COLOR, bold=True)
    if plan:
        plan_styled += " " + tmux_style(plan, fg=plan_color, bold=True)
    if stale:
        plan_styled += " " + tmux_style("stale", fg=plan_color, bold=True)
    plan_segment = (plan_plain, plan_styled)

    raw_limits = subscription.get("limits")
    limits = [limit for limit in raw_limits if isinstance(limit, dict)] if isinstance(raw_limits, list) else []
    if not limits:
        unavailable_plain = "limits?" if state == "unavailable" else "limits stale"
        unavailable_segment = (unavailable_plain, tmux_style(unavailable_plain, fg=UNAVAILABLE_COLOR, bold=True))
        return {
            "full": [plan_segment, unavailable_segment],
            "compact": [plan_segment, unavailable_segment],
            "short": [plan_segment],
            "minimum": [plan_segment],
            "quota": [],
        }

    canonical = next((limit for limit in limits if str(limit.get("id") or "").lower() == "codex"), limits[0])
    canonical_reached = bool(canonical.get("rate_limit_reached_type"))
    full_segments = [plan_segment]
    compact_segments = [plan_segment]
    short_segments = [plan_segment]
    minimum_segments = [plan_segment]
    quota_segments: list[tuple[str, str]] = []

    canonical_windows: dict[str, dict[str, Any]] = {}
    for kind in ("primary", "secondary"):
        window = canonical.get(kind)
        # Ignore retired five-hour quotas, including legacy or inferred cache entries.
        if (
            not isinstance(window, dict)
            or window.get("window_duration_minutes") == 300
            or _quota_remaining(window) is None
        ):
            continue
        canonical_windows[kind] = window
        full = _quota_segment(
            window,
            kind,
            now=now,
            stale=stale,
            reached=canonical_reached,
            compact=False,
            include_reset=True,
        )
        compact_value = _quota_segment(
            window,
            kind,
            now=now,
            stale=stale,
            reached=canonical_reached,
            compact=True,
            include_reset=True,
        )
        short = _quota_segment(
            window,
            kind,
            now=now,
            stale=stale,
            reached=canonical_reached,
            compact=True,
            include_reset=False,
        )
        if full is not None:
            full_segments.append(full)
        if compact_value is not None:
            compact_segments.append(compact_value)
        if short is not None:
            short_segments.append(short)
            if len(minimum_segments) == 1:
                minimum_segments.append(short)
                quota_segments = [short]

    named_candidates: list[tuple[bool, int, str, str, dict[str, Any]]] = []
    for limit in limits:
        if limit is canonical:
            continue
        reached = bool(limit.get("rate_limit_reached_type"))
        name = _short_limit_name(limit.get("name") or limit.get("id"))
        for kind in ("primary", "secondary"):
            window = limit.get(kind)
            remaining = _quota_remaining(window)
            if remaining is None or not isinstance(window, dict) or window.get("window_duration_minutes") == 300:
                continue
            canonical_remaining = _quota_remaining(canonical_windows.get(kind))
            if reached or canonical_remaining is None or remaining < canonical_remaining:
                named_candidates.append((reached, remaining, name, kind, window))

    if named_candidates:
        reached, _remaining, name, kind, window = min(
            named_candidates,
            key=lambda candidate: (not candidate[0], candidate[1]),
        )
        named_full = _quota_segment(
            window,
            kind,
            now=now,
            stale=stale,
            reached=reached,
            prefix=name,
            compact=False,
            include_reset=True,
        )
        named_compact = _quota_segment(
            window,
            kind,
            now=now,
            stale=stale,
            reached=reached,
            prefix=name,
            compact=True,
            include_reset=True,
        )
        named_short = _quota_segment(
            window,
            kind,
            now=now,
            stale=stale,
            reached=reached,
            prefix=name,
            compact=True,
            include_reset=False,
        )
        if named_full is not None:
            full_segments.append(named_full)
        if named_compact is not None:
            compact_segments.append(named_compact)
        if named_short is not None:
            short_segments.append(named_short)

    credits = canonical.get("credits")
    if isinstance(credits, dict) and bool(credits.get("has_credits")):
        if bool(credits.get("unlimited")):
            credit_value = "∞"
        else:
            try:
                balance = float(credits.get("balance"))
            except (TypeError, ValueError, OverflowError):
                balance = 0.0
            credit_value = f"{int(round(balance)):,}" if balance > 0 else ""
        if credit_value:
            credit_plain = f"Credits {credit_value}"
            credit_styled = tmux_style("Credits", fg=MUTED_COLOR) + " " + tmux_style(credit_value, fg=COST_OK_COLOR, bold=True)
            full_segments.append((credit_plain, credit_styled))
            compact_credit = (
                f"Cr {credit_value}",
                tmux_style("Cr", fg=MUTED_COLOR) + " " + tmux_style(credit_value, fg=COST_OK_COLOR, bold=True),
            )
            compact_segments.append(compact_credit)
            short_segments.append(compact_credit)
            if canonical_reached:
                minimum_segments.append(compact_credit)

    return {
        "full": full_segments,
        "compact": compact_segments,
        "short": short_segments,
        "minimum": minimum_segments,
        "quota": quota_segments,
    }


def _subscription_group(segments: list[tuple[str, str]]) -> tuple[str, str]:
    if not segments:
        return "", ""
    plan, *details = segments
    if not details:
        return plan
    detail_plain = " · ".join(segment[0] for segment in details)
    detail_styled = tmux_style(" · ", fg=MUTED_COLOR).join(segment[1] for segment in details)
    separator_plain = " · "
    separator_styled = tmux_style(separator_plain, fg=MUTED_COLOR)
    return (
        f"{plan[0]}{separator_plain}{detail_plain}",
        plan[1] + separator_styled + detail_styled,
    )


def render_tmux_status(
    snapshot: Snapshot,
    now: dt.datetime | None = None,
    *,
    max_width: int | None = None,
    use_tmux_style: bool = False,
    refresh_interval_minutes: int = 5,
) -> str:
    if not isinstance(snapshot, dict):
        return "AI unavailable"
    if max_width is not None and max_width <= 0:
        return ""

    metrics = snapshot.get("metrics") or {}
    quality = snapshot.get("quality") or {}
    raw_providers = snapshot.get("providers")
    providers = [str(provider).strip().lower() for provider in (raw_providers or []) if str(provider).strip()]
    provider_set = set(providers)
    scope = str(snapshot.get("scope") or "combined").strip().lower()
    subscription_tiers = (
        _subscription_render_segments(snapshot.get("subscription"), now)
        if scope in {"combined", "codex"}
        else {"full": [], "compact": [], "short": [], "minimum": [], "quota": []}
    )
    subscription_groups = {
        tier: _subscription_group(segments)
        for tier, segments in subscription_tiers.items()
    }
    has_subscription = bool(subscription_groups["minimum"][0])

    local_unavailable = raw_providers is not None and (
        not provider_set or (scope != "combined" and scope not in provider_set)
    )
    if local_unavailable and not has_subscription:
        if not use_tmux_style:
            return "AI unavailable"
        return tmux_style("AI", fg=AI_COLOR, bold=True) + " " + tmux_style("unavailable", fg=UNAVAILABLE_COLOR, bold=True)

    range_preset = str((snapshot.get("range") or {}).get("preset") or "mtd").strip().lower()
    range_short = range_short_for_preset(range_preset)
    today_total_tokens = format_tokens_short(metrics.get("today_tokens") or 0)
    range_total_tokens = format_tokens_short(metrics.get("range_tokens") or 0)
    cost = format_usd_short(metrics.get("range_cost_usd"))
    if not bool(quality.get("pricing_complete", True)) and cost != "cost?":
        cost = f"{cost}*"
    refreshed_at = format_refresh_time(snapshot.get("generated_at"), now)
    next_refresh_at = format_next_refresh_time(
        snapshot.get("generated_at"),
        interval_minutes=refresh_interval_minutes,
        now=now,
    )
    status = effective_health(snapshot, now, refresh_interval_minutes=refresh_interval_minutes)
    health_label = status if status in HEALTH_COLORS else "error"
    health_color = HEALTH_COLORS.get(health_label, HEALTH_COLORS["error"])

    ai_segment = tmux_style("AI", fg=AI_COLOR, bold=True)
    if status == "ok":
        if has_subscription:
            lead = ("", "")
        elif scope and scope != "combined":
            lead = (f"AI {scope}", ai_segment + " " + tmux_style(scope, fg=SCOPE_COLOR, bold=True))
        else:
            lead = ("AI", ai_segment)
    else:
        health_segment = tmux_style(health_label, fg=health_color, bold=True)
        if scope and scope != "combined":
            lead = (
                f"AI {scope} {status}",
                ai_segment + " " + tmux_style(scope, fg=SCOPE_COLOR, bold=True) + " " + health_segment,
            )
        else:
            lead = (f"AI {status}", ai_segment + " " + health_segment)
    ai_only = ("AI", ai_segment)

    today_group = (
        f"Today {today_total_tokens}",
        tmux_style("Today", fg=MUTED_COLOR)
        + " "
        + tmux_style(today_total_tokens, fg=TODAY_VALUE_COLOR, bold=True),
    )
    range_group = (
        f"{range_short} {range_total_tokens} · {cost}",
        tmux_style(range_short, fg=MUTED_COLOR)
        + " "
        + tmux_style(range_total_tokens, fg=RANGE_VALUE_COLOR, bold=True)
        + tmux_style(" · ", fg=MUTED_COLOR)
        + tmux_style(cost, fg=health_color if cost.endswith("*") else COST_OK_COLOR, bold=True),
    )
    time_segment = (
        f"{refreshed_at} → {next_refresh_at}",
        tmux_style(refreshed_at, fg=TODAY_VALUE_COLOR)
        + tmux_style(" → ", fg=MUTED_COLOR)
        + tmux_style(next_refresh_at, fg=RANGE_VALUE_COLOR),
    )

    local_full = [] if local_unavailable else [today_group, range_group, time_segment]
    local_compact = [] if local_unavailable else [today_group, range_group]
    local_short = [] if local_unavailable else [range_group]
    local_minimum = local_short

    if status == "error":
        candidates = [
            [lead, subscription_groups["compact"], time_segment],
            [lead, subscription_groups["short"]],
            [subscription_groups["quota"]],
            [lead],
            [ai_only],
        ]
    else:
        candidates = [
            [lead, subscription_groups["full"], *local_full],
            [lead, subscription_groups["compact"], *local_full],
            [lead, subscription_groups["compact"], *local_compact],
            [lead, subscription_groups["compact"], *local_short],
            [lead, subscription_groups["compact"]],
            [lead, subscription_groups["short"], *local_compact],
            [lead, subscription_groups["short"], *local_short],
            [lead, subscription_groups["minimum"], *local_minimum],
            [lead, subscription_groups["minimum"]],
            [subscription_groups["quota"]],
            [lead],
            [ai_only],
        ]

    separator_plain = " · "
    separator_styled = tmux_style(separator_plain, fg=MUTED_COLOR)
    selected_plain = "AI"
    selected_styled = ai_only[1]
    for candidate in candidates:
        pairs = [pair for pair in candidate if pair[0]]
        if not pairs:
            continue
        plain = separator_plain.join(pair[0] for pair in pairs)
        if max_width is None or len(plain) <= max_width:
            selected_plain = plain
            selected_styled = separator_styled.join(pair[1] for pair in pairs)
            break

    if max_width is not None and len(selected_plain) > max_width:
        selected_plain = selected_plain[:max_width]
        selected_styled = tmux_style(selected_plain, fg=AI_COLOR, bold=True)
    return selected_styled if use_tmux_style else selected_plain


def read_snapshot(path: Path) -> Snapshot | None:
    try:
        import json

        data = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return None
    return data if isinstance(data, dict) else None
