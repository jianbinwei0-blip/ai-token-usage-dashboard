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
from .tmux_status import canonical_weekly_window, parse_iso_datetime

_REFRESH_SECONDS = 300
_LOOKBACK_SECONDS = 48 * 3_600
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


def _minute_outlook(latest: list[int], earliest: list[int], reset: int) -> int | None:
    elapsed = latest[0] - earliest[0]
    used = earliest[1] - latest[1]
    if elapsed < _MIN_SPAN_SECONDS or used < _MIN_USED_POINTS or latest[1] == 0:
        return None
    # (remaining / burn rate) - (time until reset), evaluated at the last reading.
    # Integer arithmetic floors the magnitude to minutes without rounding artifacts.
    difference = latest[1] * elapsed - (reset - latest[0]) * used
    minutes = abs(difference) // (60 * used)
    return -minutes if difference < 0 else minutes


def _observe(subscription: dict, previous: dict, now: dt.datetime) -> dict:
    window = canonical_weekly_window(subscription)
    if subscription.get("state") != "ok" or not window or window.get("inferred"):
        return {}
    reset = window.get("resets_at")
    remaining = window.get("remaining_percent")
    fetched = parse_iso_datetime(subscription.get("fetched_at"))
    if type(reset) is not int or type(remaining) is not int or not fetched or not 0 <= remaining <= 100:
        return {}
    timestamp = int(fetched.timestamp())
    if not (reset - 7 * 86_400 <= timestamp < reset) or not 0 <= (now - fetched).total_seconds() < _REFRESH_SECONDS:
        return {}
    samples: list[list[int]] = []
    prior = previous.get("samples")
    if previous.get("resets_at") == reset and isinstance(prior, list):
        cutoff = max(reset - 7 * 86_400, timestamp - _LOOKBACK_SECONDS)
        for sample in prior:
            if (not isinstance(sample, list) or len(sample) != 2 or
                    type(sample[0]) is not int or type(sample[1]) is not int or not 0 <= sample[1] <= 100):
                samples.clear()
                break
            if sample[0] < cutoff:
                continue
            if sample[0] >= timestamp or (samples and (sample[0] <= samples[-1][0] or sample[1] > samples[-1][1])):
                samples.clear()
                break
            samples.append(sample)
    if samples and remaining > samples[-1][1]:
        # An increase (e.g. a credit reset or plan change) invalidates the old pace.
        samples.clear()
    latest = [timestamp, remaining]
    samples = (samples + [latest])[-600:]
    minutes = _minute_outlook(latest, samples[0], reset)
    if minutes is not None:
        subscription["weekly_outlook_minutes"] = minutes
    return {"resets_at": reset, "samples": samples}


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
                entry.update({key: cache[key] for key in ("account_key", "resets_at", "samples") if key in cache})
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
