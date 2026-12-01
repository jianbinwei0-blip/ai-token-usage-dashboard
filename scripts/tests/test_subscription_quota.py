import datetime as dt
import os
import sys
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from dashboard_core.chatgpt_subscription import CodexAppServerError
from dashboard_core.subscription_quota import get_subscription
from dashboard_core.tmux_status import weekly_quota_view


NOW = dt.datetime(2026, 11, 30, 12, tzinfo=dt.timezone.utc)
RESET = int((NOW + dt.timedelta(days=3, hours=22, minutes=49)).timestamp())


def reading(at, left, *, reset=RESET, account_key="fixture-account"):
    return {
        "version": 3, "state": "ok", "fetched_at": at.isoformat(), "account_type": "chatgpt",
        "plan": "plus", "_account_key": account_key,
        "limits": [{"id": "codex", "secondary": {"window_duration_minutes": 10080,
                                                "remaining_percent": left, "resets_at": reset}}],
    }


class SubscriptionQuotaTests(unittest.TestCase):
    def setUp(self):
        env = patch.dict(os.environ, {"AI_USAGE_CHATGPT_USAGE": "auto"})
        env.start()
        self.addCleanup(env.stop)

    def test_first_reading_with_used_quota_estimates_without_waiting_for_more_samples(self):
        with tempfile.TemporaryDirectory() as directory, patch(
            "dashboard_core.subscription_quota.fetch_chatgpt_subscription_usage",
            return_value=reading(NOW, 60),
        ) as fetch:
            runtime = Path(directory)
            for seconds in (0, 2):
                reference = NOW + dt.timedelta(seconds=seconds)
                view = weekly_quota_view(get_subscription(runtime, now=reference), reference)
                self.assertEqual(view["outlook_state"], "provisional")
                self.assertEqual(view["outlook_minutes"], 897)
                self.assertEqual(view["outlook"], "14h 57m")
            fetch.assert_called_once()
            old = NOW + dt.timedelta(minutes=16)
            view = weekly_quota_view(get_subscription(runtime, now=NOW), old)
            self.assertEqual(view["state"], "stale")
            self.assertIsNone(view["outlook"])

    def test_recent_same_account_pace_seeds_the_next_week_before_new_usage(self):
        preceding_reset = int((NOW - dt.timedelta(hours=1)).timestamp())
        reset = preceding_reset + 7 * 86_400
        start, end = NOW - dt.timedelta(hours=48), NOW - dt.timedelta(hours=2)
        waiting, later = NOW - dt.timedelta(minutes=5), NOW + dt.timedelta(minutes=5)
        aged_out = NOW + dt.timedelta(days=3)
        inferred = reading(waiting, 100, reset=reset)
        inferred["limits"][0]["secondary"]["inferred"] = True
        for account_key in ("fixture-account", "different"):
            with self.subTest(account_key=account_key), tempfile.TemporaryDirectory() as directory, patch(
                "dashboard_core.subscription_quota.fetch_chatgpt_subscription_usage",
                side_effect=[reading(start, 80, reset=preceding_reset), reading(end, 40, reset=preceding_reset),
                             inferred.copy(), reading(NOW, 100, reset=reset, account_key=account_key),
                             reading(later, 100, reset=reset, account_key=account_key),
                             reading(aged_out, 100, reset=reset, account_key=account_key)],
            ):
                runtime = Path(directory)
                get_subscription(runtime, now=start)
                get_subscription(runtime, now=end)
                view = weekly_quota_view(get_subscription(runtime, now=waiting), waiting)
                self.assertIsNone(view["outlook"], "Don't project against an inferred window")
                for reference, expected in ((NOW, -3120), (later, -3115), (aged_out, None)):
                    view = weekly_quota_view(get_subscription(runtime, now=reference), reference)
                    if account_key != "fixture-account":
                        expected = None
                    self.assertEqual(view["outlook_state"], "no_pace" if expected is None else "provisional")
                    self.assertEqual(view["outlook_minutes"], expected)

    def test_early_estimate_keeps_a_supported_previous_pace_after_one_tick_of_use(self):
        preceding_reset = int((NOW - dt.timedelta(hours=1)).timestamp())
        reset = preceding_reset + 7 * 86_400
        observations = [
            (NOW - dt.timedelta(hours=48), 80, preceding_reset),
            (NOW - dt.timedelta(hours=2), 40, preceding_reset),
            (NOW, 100, reset),
            (NOW + dt.timedelta(minutes=5), 99, reset),
        ]
        with tempfile.TemporaryDirectory() as directory, patch(
            "dashboard_core.subscription_quota.fetch_chatgpt_subscription_usage",
            side_effect=[reading(at, left, reset=window) for at, left, window in observations],
        ):
            for at, _, _ in observations:
                view = weekly_quota_view(get_subscription(Path(directory), now=at), at)
            self.assertEqual(view["outlook_state"], "provisional")
            # 99 / (40 points / 46 hours), minus the time until reset.
            self.assertEqual(view["outlook_minutes"], -3184)

    def test_same_window_observations_render_signed_minute_difference(self):
        for elapsed, previous, remaining, minutes, label in (
            (83690, 70, 60, 2680, "1d 20h 40m"),
            (60180, 40, 30, -2680, "-1d 20h 40m"),
        ):
            with self.subTest(label=label), tempfile.TemporaryDirectory() as directory:
                start = NOW - dt.timedelta(seconds=elapsed)
                with patch("dashboard_core.subscription_quota.fetch_chatgpt_subscription_usage",
                           side_effect=[reading(start, previous), reading(NOW, remaining)]) as fetch:
                    first = get_subscription(Path(directory), now=start)
                    latest = get_subscription(Path(directory), now=NOW)
                    # Another surface can read the same result without making a second provider call.
                    cached = get_subscription(Path(directory), now=NOW + dt.timedelta(seconds=10))
                self.assertEqual(fetch.call_count, 2)
                self.assertEqual(latest, cached)
                self.assertNotIn("_account_key", latest)
                self.assertEqual(weekly_quota_view(first, start)["outlook_state"], "provisional")
                view = weekly_quota_view(latest, NOW)
                self.assertEqual(view["reset"], "3d 22h 49m")
                self.assertEqual(view["outlook_minutes"], minutes)
                self.assertEqual(view["outlook"], label)
                self.assertEqual(view["outlook_state"], "ready")

    def test_measured_outlook_can_use_a_reading_from_the_third_day(self):
        start = NOW - dt.timedelta(hours=60)
        with tempfile.TemporaryDirectory() as directory, patch(
            "dashboard_core.subscription_quota.fetch_chatgpt_subscription_usage",
            side_effect=[reading(start, 80), reading(NOW, 60)],
        ):
            runtime = Path(directory)
            get_subscription(runtime, now=start)
            view = weekly_quota_view(get_subscription(runtime, now=NOW), NOW)
            self.assertEqual(view["outlook_state"], "ready")
            self.assertEqual(view["outlook_minutes"], 5111)

    def test_clock_and_failed_lookup_never_leave_a_numeric_forecast(self):
        start = NOW - dt.timedelta(seconds=83690)
        attempted = NOW + dt.timedelta(minutes=5)
        with tempfile.TemporaryDirectory() as directory, patch(
            "dashboard_core.subscription_quota.fetch_chatgpt_subscription_usage",
            side_effect=[reading(start, 70), reading(NOW, 60), CodexAppServerError("private detail")],
        ):
            runtime = Path(directory)
            get_subscription(runtime, now=start)
            latest = get_subscription(runtime, now=NOW)
            self.assertEqual(weekly_quota_view(latest, NOW)["outlook"], "1d 20h 40m")
            for reference in (NOW + dt.timedelta(minutes=16), dt.datetime.fromtimestamp(RESET, dt.timezone.utc)):
                self.assertIsNone(weekly_quota_view(latest, reference)["outlook"])
            stale = get_subscription(runtime, now=attempted)
            self.assertEqual(stale["state"], "stale")
            self.assertNotIn("private detail", str(stale))
            view = weekly_quota_view(stale, attempted)
            self.assertEqual(view["remaining_percent"], 60)
            self.assertIsNone(view["outlook"])

    def test_weak_samples_are_provisional_and_unrelated_history_does_not_affect_the_estimate(self):
        for name, span, current, state, minutes in (
            ("another account", 20, reading(NOW, 60, account_key="different"), "provisional", 897),
            ("unknown account", 20, reading(NOW, 60, account_key=None), "provisional", 897),
            ("different reset", 20, reading(NOW, 60, reset=RESET + 86_400), "provisional", -2702),
            ("below minimum hours", 5, reading(NOW, 60), "provisional", 897),
            ("below precision threshold", 20, reading(NOW, 69), "provisional", 4084),
            ("one five-minute tick", 1 / 12, reading(NOW, 69), "provisional", 4084),
            ("outside lookback", 73, reading(NOW, 60), "provisional", 897),
            ("exhausted", 20, reading(NOW, 0), "unavailable", None),
        ):
            start = NOW - dt.timedelta(hours=span)
            with self.subTest(name=name), tempfile.TemporaryDirectory() as directory, patch(
                "dashboard_core.subscription_quota.fetch_chatgpt_subscription_usage",
                side_effect=[reading(start, 70), current],
            ):
                runtime = Path(directory)
                get_subscription(runtime, now=start)
                view = weekly_quota_view(get_subscription(runtime, now=NOW), NOW)
                self.assertEqual(view["outlook_state"], state)
                self.assertEqual(view["outlook_minutes"], minutes)

    def test_same_window_quota_refill_requires_new_observations(self):
        start, shortly_after = NOW - dt.timedelta(hours=20), NOW + dt.timedelta(minutes=5)
        mature = NOW + dt.timedelta(hours=6)
        with tempfile.TemporaryDirectory() as directory, patch(
            "dashboard_core.subscription_quota.fetch_chatgpt_subscription_usage",
            side_effect=[reading(start, 70), reading(NOW, 95), reading(shortly_after, 94), reading(mature, 90)],
        ):
            runtime = Path(directory)
            get_subscription(runtime, now=start)
            view = weekly_quota_view(get_subscription(runtime, now=NOW), NOW)
            self.assertEqual(view["outlook_state"], "no_pace")
            self.assertIsNone(view["outlook"])
            self.assertAlmostEqual(view["daily_budget_percent"], 95 * 86_400 / (RESET - NOW.timestamp()))
            view = weekly_quota_view(get_subscription(runtime, now=shortly_after), shortly_after)
            self.assertEqual(view["outlook_state"], "provisional")
            self.assertEqual(view["outlook_minutes"], -5214)
            view = weekly_quota_view(get_subscription(runtime, now=mature), mature)
            self.assertEqual(view["outlook_state"], "ready")
            self.assertIsNotNone(view["outlook"])

    def test_refill_after_the_lookback_still_invalidates_the_week_to_date_rate(self):
        earlier = NOW - dt.timedelta(days=3, minutes=30)
        with tempfile.TemporaryDirectory() as directory, patch(
            "dashboard_core.subscription_quota.fetch_chatgpt_subscription_usage",
            side_effect=[reading(earlier, 65), reading(NOW, 95)],
        ):
            runtime = Path(directory)
            get_subscription(runtime, now=earlier)
            view = weekly_quota_view(get_subscription(runtime, now=NOW), NOW)
            self.assertEqual(view["outlook_state"], "no_pace")
            self.assertIsNone(view["outlook_minutes"])
            self.assertIsNotNone(view["daily_budget_percent"])

    def test_zero_difference_is_not_missing_or_negative_zero(self):
        start = NOW - dt.timedelta(seconds=113780)
        with tempfile.TemporaryDirectory() as directory, patch(
            "dashboard_core.subscription_quota.fetch_chatgpt_subscription_usage",
            side_effect=[reading(start, 40), reading(NOW, 30)],
        ):
            runtime = Path(directory)
            get_subscription(runtime, now=start)
            view = weekly_quota_view(get_subscription(runtime, now=NOW), NOW)
            self.assertEqual(view["outlook_state"], "ready")
            self.assertEqual(view["outlook_minutes"], 0)
            self.assertEqual(view["outlook"], "0m")

    def test_launchd_default_and_explicit_local_codex_share_the_same_quota(self):
        start = NOW - dt.timedelta(seconds=83690)
        with tempfile.TemporaryDirectory() as directory, patch.dict(os.environ, {"PATH": "/usr/bin"}), patch(
            "dashboard_core.subscription_quota.Path.home", return_value=Path(directory),
        ), patch("dashboard_core.subscription_quota.fetch_chatgpt_subscription_usage",
                 side_effect=[reading(start, 70), reading(NOW, 60)]) as fetch:
            runtime = Path(directory)
            executable = runtime / ".local/bin/codex"
            executable.parent.mkdir(parents=True)
            executable.touch(mode=0o700)
            # Other machine-wide installations must not affect this isolated check.
            with patch("dashboard_core.subscription_quota.os.access", side_effect=lambda path, _: path == executable):
                get_subscription(runtime, codex_binary="codex", now=start)
                get_subscription(runtime, codex_binary=executable, now=NOW)
                latest = get_subscription(runtime, codex_binary="codex", now=NOW)
            self.assertEqual(weekly_quota_view(latest, NOW)["outlook"], "1d 20h 40m")
            self.assertEqual(fetch.call_count, 2)
            self.assertTrue(all(call.kwargs["codex_binary"] == str(executable) for call in fetch.call_args_list))

    def test_lookup_off_does_not_read_or_write_a_cache(self):
        with tempfile.TemporaryDirectory() as directory, patch(
            "dashboard_core.subscription_quota.fetch_chatgpt_subscription_usage",
        ) as fetch:
            runtime = Path(directory)
            view = weekly_quota_view(get_subscription(runtime, now=NOW, mode="off"), NOW)
            self.assertEqual(view["state"], "not_applicable")
            self.assertEqual(list(runtime.iterdir()), [])
            fetch.assert_not_called()


if __name__ == "__main__":
    unittest.main()
