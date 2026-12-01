"""One quota lookup and recent reading series for the dashboard and status collector."""
from __future__ import annotations

import datetime as dt
import hashlib
import json
import math
import os
from pathlib import Path
import shutil
import threading

from .chatgpt_subscription import (
    CodexAppServerError,
    SUBSCRIPTION_SNAPSHOT_VERSION,
    fetch_chatgpt_subscription_usage,
    reconcile_chatgpt_subscription_usage,
)
from .storage import accounting_lock, atomic_write_text
from .tmux_status import (
    WEEKLY_QUOTA_SECONDS,
    canonical_weekly_window,
    parse_iso_datetime,
    project_quota_outlook_minutes,
    weekly_window_usage,
)

_REFRESH_SECONDS = 300
_LOOKBACK_SECONDS = 3 * 86_400
_MAX_SAMPLES = _LOOKBACK_SECONDS // _REFRESH_SECONDS + 1
_MIN_SPAN_SECONDS = 6 * 3_600
_MIN_USED_POINTS = 2
_MAX_CACHE_BYTES = 256 * 1_024
_QUOTA_LOCK = threading.RLock()


def _empty_subscription(state: str, now: dt.datetime) -> dict:
    return {"version": SUBSCRIPTION_SNAPSHOT_VERSION, "state": state,
            "fetched_at": now.isoformat(), "account_type": None}


def _failed_subscription(previous: dict | None, now: dt.datetime) -> dict:
    if (not previous or previous.get("account_type") != "chatgpt"
            or not isinstance(previous.get("limits"), list) or not previous["limits"]):
        return _empty_subscription("unavailable", now)
    fallback = {**previous, "state": "stale", "last_attempted_at": now.isoformat()}
    fallback.pop("weekly_outlook_minutes", None)
    fallback.pop("weekly_outlook_estimate_minutes", None)
    return reconcile_chatgpt_subscription_usage(fallback, previous, now=now)


def _codex_command(command: str) -> str:
    executable = shutil.which(command)
    if executable is not None:
        return executable
    if command == "codex":
        # A launchd dashboard may not inherit the shell's Homebrew or local bin paths.
        for directory in (Path("/opt/homebrew/bin"), Path("/usr/local/bin"), Path.home() / ".local/bin"):
            candidate = directory / command
            if candidate.is_file() and os.access(candidate, os.X_OK):
                return str(candidate)
    return command


def _cache_path(runtime_dir: Path, codex_binary: str) -> Path:
    # Separate CLI homes/sources without persisting paths or including them in output.
    home = Path(os.environ.get("CODEX_HOME") or Path.home() / ".codex").expanduser().resolve()
    binary = Path(codex_binary).expanduser().resolve()
    scope = hashlib.sha256(f"{home}\0{binary}".encode()).hexdigest()[:24]
    return runtime_dir / "tmp" / f"chatgpt_quota.v1.{scope}.json"


def _read_cache(path: Path) -> dict:
    try:
        with path.open("rb") as handle:
            data = handle.read(_MAX_CACHE_BYTES + 1)
        if len(data) > _MAX_CACHE_BYTES:
            return {}
        payload = json.loads(data)
    except (OSError, ValueError):
        return {}
    if not isinstance(payload, dict) or payload.get("version") != 1:
        return {}
    subscription = payload.get("subscription")
    if not isinstance(subscription, dict) or subscription.get("version") != SUBSCRIPTION_SNAPSHOT_VERSION:
        return {}
    return payload


def _retained_history(previous: dict) -> dict:
    return {key: previous[key] for key in ("resets_at", "samples", "prior_window", "replenished") if key in previous}


def _valid_sample(sample: object) -> bool:
    return (isinstance(sample, list) and len(sample) == 2 and
            type(sample[0]) is int and type(sample[1]) is int and 0 <= sample[1] <= 100)


def _recent_samples(record: dict, reset: int, timestamp: int) -> list[list[int]]:
    prior = record.get("samples")
    if not isinstance(prior, list):
        return []
    samples: list[list[int]] = []
    cutoff = max(reset - WEEKLY_QUOTA_SECONDS, timestamp - _LOOKBACK_SECONDS)
    latest_allowed = min(reset, timestamp)
    for sample in prior:
        if not _valid_sample(sample):
            return []
        if sample[0] < cutoff:
            continue
        if sample[0] >= latest_allowed or (samples and (sample[0] <= samples[-1][0] or sample[1] > samples[-1][1])):
            return []
        samples.append(sample)
    return samples


def _sample_usage(samples: list[list[int]]) -> tuple[int, int]:
    if not samples:
        return 0, 0
    return samples[-1][0] - samples[0][0], samples[0][1] - samples[-1][1]


def _supports_rate(elapsed: int, used: int) -> bool:
    return elapsed >= _MIN_SPAN_SECONDS and used >= _MIN_USED_POINTS


def _observe(subscription: dict, previous: dict, now: dt.datetime) -> dict:
    window = canonical_weekly_window(subscription)
    if subscription.get("state") != "ok" or not window or window.get("inferred"):
        return _retained_history(previous)
    reset = window.get("resets_at")
    remaining = window.get("remaining_percent")
    fetched = parse_iso_datetime(subscription.get("fetched_at"))
    if type(reset) is not int or type(remaining) is not int or not fetched or not 0 <= remaining <= 100:
        return _retained_history(previous)
    timestamp = int(fetched.timestamp())
    window_start = reset - WEEKLY_QUOTA_SECONDS
    if not (window_start <= timestamp < reset) or not 0 <= (now - fetched).total_seconds() < _REFRESH_SECONDS:
        return _retained_history(previous)

    same_window = previous.get("resets_at") == reset
    samples = _recent_samples(previous, reset, timestamp) if same_window else []
    prior_window = previous.get("prior_window") if same_window else previous
    replenished = same_window and previous.get("replenished") is True
    stored = previous.get("samples")
    previous_sample = stored[-1] if same_window and isinstance(stored, list) and stored else None
    if (_valid_sample(previous_sample) and window_start <= previous_sample[0] < timestamp
            and remaining > previous_sample[1]):
        # Even a reading too old to set the pace can reveal a mid-window refill.
        samples.clear()
        prior_window = None
        replenished = True

    latest = [timestamp, remaining]
    samples.append(latest)
    samples = samples[-_MAX_SAMPLES:]
    history = {"resets_at": reset, "samples": samples}
    if replenished:
        history["replenished"] = True
        subscription["weekly_quota_replenished"] = True
    # Measure the previous window separately so its reset isn't counted as use.
    prior_usage = (0, 0)
    prior_reset = prior_window.get("resets_at") if isinstance(prior_window, dict) else None
    if type(prior_reset) is int and prior_reset <= window_start:
        prior_samples = _recent_samples(prior_window, prior_reset, timestamp)
        if len(prior_samples) >= 2:
            history["prior_window"] = {"resets_at": prior_reset, "samples": prior_samples}
            prior_usage = _sample_usage(prior_samples)

    recent_usage = _sample_usage(samples)
    measured = _supports_rate(*recent_usage)
    seconds_left = reset - timestamp
    if measured:
        elapsed, used = recent_usage
    else:
        # Don't extrapolate a brief or one-point drop over the rest of the week
        # when a more substantial same-account rate is available.
        window_usage = (0, 0) if replenished else weekly_window_usage(remaining, seconds_left)
        evidence = (recent_usage, window_usage, prior_usage)
        elapsed, used = max(
            (usage for usage in evidence if usage[0] > 0 and usage[1] > 0),
            key=lambda usage: (_supports_rate(*usage), usage), default=(0, 0),
        )
    minutes = project_quota_outlook_minutes(remaining, elapsed, used, seconds_left)
    if minutes is not None:
        key = "weekly_outlook_minutes" if measured else "weekly_outlook_estimate_minutes"
        subscription[key] = minutes
    return history


def get_subscription(
    runtime_dir: Path,
    *,
    mode: str | None = None,
    codex_binary: str | Path | None = None,
    timeout_seconds: float | None = None,
    now: dt.datetime | None = None,
) -> dict:
    """Return only normalized subscription data, not the private identity or samples."""
    reference = now or dt.datetime.now(dt.timezone.utc)
    if reference.tzinfo is None:
        reference = reference.replace(tzinfo=dt.timezone.utc)
    reference = reference.astimezone(dt.timezone.utc)
    if (mode if mode is not None else os.environ.get("AI_USAGE_CHATGPT_USAGE", "auto")).strip().lower() != "auto":
        return _empty_subscription("not_applicable", reference)
    binary = _codex_command(str(codex_binary) if codex_binary is not None else os.environ.get("AI_USAGE_CODEX_BIN", "codex"))
    if timeout_seconds is None:
        try:
            timeout_seconds = float(os.environ.get("AI_USAGE_CHATGPT_TIMEOUT_SECONDS", "3"))
        except ValueError:
            timeout_seconds = 3.0
    if not math.isfinite(timeout_seconds):
        timeout_seconds = 3.0

    try:
        path = _cache_path(runtime_dir, binary)
        with accounting_lock(path, mutex=_QUOTA_LOCK):
            if now is None:
                reference = dt.datetime.now(dt.timezone.utc)
            epoch = int(reference.timestamp())
            cache = _read_cache(path)
            previous = cache.get("subscription")
            attempted = cache.get("attempted_at")
            if previous and type(attempted) is int and attempted <= epoch and attempted // _REFRESH_SECONDS == epoch // _REFRESH_SECONDS:
                return previous
            entry = {"version": 1, "attempted_at": epoch}
            try:
                current = fetch_chatgpt_subscription_usage(codex_binary=binary, timeout_seconds=timeout_seconds,
                                                           now=reference, include_account_key=True)
            except CodexAppServerError:
                subscription = _failed_subscription(previous, reference)
                if "account_key" in cache:
                    entry["account_key"] = cache["account_key"]
                entry.update(_retained_history(cache))
            else:
                identity = current.pop("_account_key", None)
                same_account = bool(identity and identity == cache.get("account_key"))
                subscription = reconcile_chatgpt_subscription_usage(current, previous if same_account else None, now=reference)
                if identity:
                    entry["account_key"] = identity
                    entry.update(_observe(subscription, cache if same_account else {}, reference))
            entry["subscription"] = subscription
            atomic_write_text(path, json.dumps(entry, separators=(",", ":"), allow_nan=False))
            return subscription
    except (OSError, RuntimeError):
        # Quota history is optional; the token dashboard must still work.
        return _empty_subscription("unavailable", reference)


def stale_legacy_subscription(previous: dict | None, now: dt.datetime) -> dict:
    """Retain old status-cache fields on a failed upgrade, never their forecast."""
    return _failed_subscription(previous, now.astimezone(dt.timezone.utc))
