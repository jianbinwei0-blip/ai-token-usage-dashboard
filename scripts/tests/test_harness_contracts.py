import json
import re
import sys
import tempfile
import unittest
from datetime import datetime, timezone
from pathlib import Path
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from dashboard_core.collectors import load_persistent_parse_caches
from dashboard_core.config import DashboardConfig
from dashboard_core.pipeline import recalc_dashboard
from dashboard_core.pricing import BUILTIN_RATE_CARD


HTML_TEMPLATE = """<!DOCTYPE html>
<html lang=\"en\">
<head><meta charset=\"UTF-8\" /><title>Fixture</title></head>
<body>
  <main>
    <section class=\"panel range-panel\">
      <div class=\"usage-chart-control-group\">
        <label for=\"usageProvider\">Provider</label>
        <select id=\"usageProvider\" class=\"usage-chart-sort\" aria-label=\"Usage provider\">
          <option value=\"combined\">Combined</option>
          <option value=\"codex\">Codex</option>
          <option value=\"claude\">Claude</option>
        </select>
      </div>
    </section>
    <section class=\"stats\">
      <article class=\"stat\"><div class=\"label\">placeholder</div><div class=\"value\">0</div></article>
    </section>
    <section class=\"table-wrap\">
      <table>
        <tbody id=\"dailyUsageTableBody\">
          <tr><td><span class=\"rank\">1</span></td><td>2026-01-01</td><td class=\"num\">0</td><td class=\"num\">0</td><td class=\"num\">0</td><td class=\"num\">0</td><td class=\"num total-col\">0</td></tr>
        </tbody>
      </table>
    </section>
    <section class=\"table-wrap\">
      <table>
        <tbody id=\"usageBreakdownTableBody\">
          <tr><td><span class=\"rank\">1</span></td><td>cli</td><td>model</td><td class=\"num\">0</td><td class=\"num\">0</td><td class=\"num\">0</td><td class=\"num\">0</td><td class=\"num total-col\">0</td></tr>
        </tbody>
      </table>
    </section>
  </main>
  <script id=\"usageDataset\" type=\"application/json\">{}</script>
</body>
</html>
"""


class HarnessContractsTests(unittest.TestCase):
    def _accounting_rows(self, rows):
        # Preserve exact old accounting assertions while checking the additive view contract.
        for row in rows:
            self.assertEqual(sum(item['total_tokens'] for item in row['investigation_rows']), row['total_tokens'])
            self.assertAlmostEqual(sum(item['total_cost_usd'] for item in row['investigation_rows']), row['total_cost_usd'], places=9)
            self.assertEqual(sum(source['total_tokens'] for source in row['cost_sources'].values()), row['total_tokens'])
        return [{key: value for key, value in row.items() if key not in {'investigation_rows', 'cost_sources'}} for row in rows]

    def _write_jsonl(self, path: Path, rows: list[dict]) -> None:
        path.parent.mkdir(parents=True, exist_ok=True)
        with path.open("w", encoding="utf-8") as handle:
            for row in rows:
                handle.write(json.dumps(row) + "\n")

    def _read_dataset_from_html(self, html: str) -> dict:
        match = re.search(
            r'<script id="usageDataset" type="application/json">(.*?)</script>',
            html,
            flags=re.DOTALL,
        )
        self.assertIsNotNone(match)
        return json.loads(match.group(1))

    def test_recalc_pipeline_is_deterministic_with_fixed_clock(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            root = Path(tmpdir)
            dashboard_path = root / "dashboard" / "index.html"
            dashboard_path.parent.mkdir(parents=True, exist_ok=True)
            dashboard_path.write_text(HTML_TEMPLATE, encoding="utf-8")

            codex_root = root / "codex"
            claude_root = root / "claude"

            self._write_jsonl(
                codex_root / "2026" / "03" / "03" / "session-a.jsonl",
                [
                    {
                        "type": "session_meta",
                        "payload": {
                            "id": "codex-session-a",
                            "originator": "codex_cli_rs",
                        },
                    },
                    {
                        "type": "turn_context",
                        "payload": {
                            "model": "gpt-5.2",
                        },
                    },
                    {
                        "type": "event_msg",
                        "payload": {
                            "type": "token_count",
                            "info": {
                                "total_token_usage": {
                                    "input_tokens": 100,
                                    "cached_input_tokens": 20,
                                    "output_tokens": 20,
                                    "total_tokens": 120,
                                }
                            },
                        },
                    },
                ],
            )

            # Keep the two providers on distinct local dates regardless of the host timezone.
            claude_local = datetime(2026, 3, 2, 21)
            self._write_jsonl(
                claude_root / "project-a" / "session.jsonl",
                [
                    {
                        "requestId": "r-1",
                        "sessionId": "s-1",
                        "timestamp": claude_local.astimezone(timezone.utc).isoformat(),
                        "message": {
                            "model": "claude-sonnet-4-6",
                            "usage": {
                                "input_tokens": 10,
                                "cache_creation_input_tokens": 3,
                                "cache_read_input_tokens": 2,
                                "output_tokens": 5,
                            },
                        },
                    }
                ],
            )

            config = DashboardConfig(
                host="127.0.0.1",
                port=8765,
                dashboard_html=dashboard_path,
                sessions_root=codex_root,
                claude_projects_root=claude_root,
                pi_agent_root=root / "pi-agent",
                dsh_home=root / "dsh-home",
            )
            fixed_now = datetime(2026, 3, 4, 15, 0, tzinfo=timezone.utc)

            payload_first = recalc_dashboard(config, now=fixed_now)
            html_first = dashboard_path.read_text(encoding="utf-8")

            payload_second = recalc_dashboard(config, now=fixed_now)
            html_second = dashboard_path.read_text(encoding="utf-8")

            self.assertEqual(payload_first, payload_second)
            self.assertEqual(html_first, html_second)
            self.assertEqual(html_first.count('id="usageDataset"'), 1)

            dataset = self._read_dataset_from_html(html_first)
            self.assertEqual(dataset["generated_at"], fixed_now.isoformat())
            self.assertEqual(
                dataset["providers_available"],
                {"codex": True, "claude": True, "pi": False, "dsh": False, "combined": True},
            )
            self.assertEqual(payload_first["input_tokens"], 110)
            self.assertEqual(payload_first["output_tokens"], 25)
            self.assertEqual(payload_first["cached_tokens"], 25)
            self.assertEqual(payload_first["ytd_total_tokens"], 140)
            self.assertAlmostEqual(payload_first["input_cost_usd"], 0.00023)
            self.assertAlmostEqual(payload_first["output_cost_usd"], 0.000375)
            self.assertAlmostEqual(payload_first["cached_cost_usd"], 0.00001685)
            self.assertAlmostEqual(payload_first["total_cost_usd"], 0.00062185)
            self.assertTrue(payload_first["cost_complete"])
            self.assertEqual(payload_first["pricing"]["warning_count"], 0)
            self.assertEqual(payload_first["providers"]["combined"]["input_tokens"], 110)
            self.assertEqual(payload_first["providers"]["combined"]["output_tokens"], 25)
            self.assertEqual(payload_first["providers"]["combined"]["cached_tokens"], 25)
            self.assertAlmostEqual(payload_first["providers"]["combined"]["total_cost_usd"], 0.00062185)

            combined_rows = dataset["providers"]["combined"]["rows"]
            claude_day = claude_local.date().isoformat()
            self.assertEqual(
                self._accounting_rows(combined_rows),
                [
                    {
                        "date": "2026-03-03",
                        "sessions": 1,
                        "input_tokens": 100,
                        "output_tokens": 20,
                        "cached_tokens": 20,
                        "total_tokens": 120,
                        "input_cost_usd": 0.0002,
                        "output_cost_usd": 0.0003,
                        "cached_cost_usd": 0.000005,
                        "total_cost_usd": 0.000505,
                        "cost_complete": True,
                        "cost_status": "complete",
                        "breakdown_rows": [
                            {
                                "agent_cli": "codex_cli_rs",
                                "model": "gpt-5.2",
                                "sessions": 1,
                                "input_tokens": 100,
                                "output_tokens": 20,
                                "cached_tokens": 20,
                                "total_tokens": 120,
                                "input_cost_usd": 0.0002,
                                "output_cost_usd": 0.0003,
                                "cached_cost_usd": 0.000005,
                                "total_cost_usd": 0.000505,
                                "cost_complete": True,
                                "cost_status": "complete",
                            }
                        ],
                    },
                    {
                        "date": claude_day,
                        "sessions": 1,
                        "input_tokens": 10,
                        "output_tokens": 5,
                        "cached_tokens": 5,
                        "total_tokens": 20,
                        "input_cost_usd": 0.00003,
                        "output_cost_usd": 0.000075,
                        "cached_cost_usd": 0.00001185,
                        "total_cost_usd": 0.00011685,
                        "cost_complete": True,
                        "cost_status": "complete",
                        "breakdown_rows": [
                            {
                                "agent_cli": "claude-code",
                                "model": "claude-sonnet-4-6",
                                "sessions": 1,
                                "input_tokens": 10,
                                "output_tokens": 5,
                                "cached_tokens": 5,
                                "total_tokens": 20,
                                "input_cost_usd": 0.00003,
                                "output_cost_usd": 0.000075,
                                "cached_cost_usd": 0.00001185,
                                "total_cost_usd": 0.00011685,
                                "cost_complete": True,
                                "cost_status": "complete",
                            }
                        ],
                    },
                ],
            )
            self.assertEqual(
                dataset["providers"]["combined"]["activity_rows"],
                [
                    {
                        "date": claude_day,
                        "hour": claude_local.hour,
                        "sessions": 1,
                        "input_tokens": 10,
                        "output_tokens": 5,
                        "cached_tokens": 5,
                        "total_tokens": 20,
                        "input_cost_usd": 0.00003,
                        "output_cost_usd": 0.000075,
                        "cached_cost_usd": 0.00001185,
                        "total_cost_usd": 0.00011685,
                        "cost_complete": True,
                        "cost_status": "complete",
                    },
                    {
                        "date": "2026-03-03",
                        "hour": 0,
                        "sessions": 1,
                        "input_tokens": 100,
                        "output_tokens": 20,
                        "cached_tokens": 20,
                        "total_tokens": 120,
                        "input_cost_usd": 0.0002,
                        "output_cost_usd": 0.0003,
                        "cached_cost_usd": 0.000005,
                        "total_cost_usd": 0.000505,
                        "cost_complete": True,
                        "cost_status": "complete",
                    },
                ],
            )

    def test_recalc_pipeline_clamps_current_week_end_on_monday(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            root = Path(tmpdir)
            dashboard_path = root / "dashboard" / "index.html"
            dashboard_path.parent.mkdir(parents=True, exist_ok=True)
            dashboard_path.write_text(HTML_TEMPLATE, encoding="utf-8")

            codex_root = root / "codex"
            claude_root = root / "claude"

            self._write_jsonl(
                codex_root / "2026" / "03" / "02" / "session-monday.jsonl",
                [
                    {
                        "type": "event_msg",
                        "payload": {
                            "type": "token_count",
                            "info": {
                                "total_token_usage": {
                                    "input_tokens": 700,
                                    "cached_input_tokens": 0,
                                    "output_tokens": 77,
                                    "total_tokens": 777,
                                }
                            },
                        },
                    }
                ],
            )

            config = DashboardConfig(
                host="127.0.0.1",
                port=8765,
                dashboard_html=dashboard_path,
                sessions_root=codex_root,
                claude_projects_root=claude_root,
                pi_agent_root=root / "pi-agent",
                dsh_home=root / "dsh-home",
            )
            monday_now = datetime(2026, 3, 2, 18, 0, tzinfo=timezone.utc)

            recalc_dashboard(config, now=monday_now)
            html = dashboard_path.read_text(encoding="utf-8")

            self.assertIn('<div class="label">Current Week</div>', html)
            self.assertEqual(html.count('id="usageDataset"'), 1)

    def test_recalc_pipeline_includes_today_in_current_week_range(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            root = Path(tmpdir)
            dashboard_path = root / "dashboard" / "index.html"
            dashboard_path.parent.mkdir(parents=True, exist_ok=True)
            dashboard_path.write_text(HTML_TEMPLATE, encoding="utf-8")

            codex_root = root / "codex"
            claude_root = root / "claude"

            self._write_jsonl(
                codex_root / "2026" / "03" / "03" / "session-tuesday.jsonl",
                [
                    {
                        "type": "event_msg",
                        "payload": {
                            "type": "token_count",
                            "info": {
                                "total_token_usage": {
                                    "input_tokens": 450,
                                    "cached_input_tokens": 0,
                                    "output_tokens": 50,
                                    "total_tokens": 500,
                                }
                            },
                        },
                    }
                ],
            )
            self._write_jsonl(
                codex_root / "2026" / "03" / "04" / "session-wednesday.jsonl",
                [
                    {
                        "type": "event_msg",
                        "payload": {
                            "type": "token_count",
                            "info": {
                                "total_token_usage": {
                                    "input_tokens": 200,
                                    "cached_input_tokens": 0,
                                    "output_tokens": 50,
                                    "total_tokens": 250,
                                }
                            },
                        },
                    }
                ],
            )

            config = DashboardConfig(
                host="127.0.0.1",
                port=8765,
                dashboard_html=dashboard_path,
                sessions_root=codex_root,
                claude_projects_root=claude_root,
                pi_agent_root=root / "pi-agent",
                dsh_home=root / "dsh-home",
            )
            wednesday_now = datetime(2026, 3, 4, 18, 0, tzinfo=timezone.utc)

            recalc_dashboard(config, now=wednesday_now)
            html = dashboard_path.read_text(encoding="utf-8")

            self.assertIn('<div class="label">Today</div>', html)
            self.assertIn('<div class="label">Current Week</div>', html)
            self.assertIn('<div class="label">Active Days</div>', html)
            self.assertIn('<div class="label">Peak Day</div>', html)
            self.assertGreaterEqual(html.count('<div class="label">Monthly</div>'), 2)
            self.assertGreaterEqual(html.count('<div class="label">Weekly</div>'), 2)
            self.assertGreaterEqual(html.count('<div class="label">Daily</div>'), 2)
            self.assertGreaterEqual(html.count('<div class="label">Input</div>'), 2)
            self.assertGreaterEqual(html.count('<div class="label">Output</div>'), 2)
            self.assertGreaterEqual(html.count('<div class="label">Total</div>'), 3)
            self.assertGreaterEqual(html.count('<div class="label">Cached</div>'), 1)
            self.assertNotIn("Monthly Avg Cost", html)
            self.assertNotIn("Highest Single Day", html)
            self.assertLess(html.index('<div class="label">Today</div>'), html.index("Range Snapshot"))
            self.assertEqual(html.count('id="usageDataset"'), 1)

    def test_recalc_pipeline_marks_partial_cost_when_model_pricing_is_unmapped(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            root = Path(tmpdir)
            dashboard_path = root / "dashboard" / "index.html"
            dashboard_path.parent.mkdir(parents=True, exist_ok=True)
            dashboard_path.write_text(HTML_TEMPLATE, encoding="utf-8")

            codex_root = root / "codex"
            self._write_jsonl(
                codex_root / "2026" / "03" / "03" / "session-unknown.jsonl",
                [
                    {
                        "type": "turn_context",
                        "payload": {
                            "model": "unknown-model",
                        },
                    },
                    {
                        "type": "event_msg",
                        "payload": {
                            "type": "token_count",
                            "info": {
                                "total_token_usage": {
                                    "input_tokens": 10,
                                    "cached_input_tokens": 0,
                                    "output_tokens": 5,
                                    "total_tokens": 15,
                                }
                            },
                        },
                    },
                ],
            )

            config = DashboardConfig(
                host="127.0.0.1",
                port=8765,
                dashboard_html=dashboard_path,
                sessions_root=codex_root,
                claude_projects_root=root / "claude",
                pi_agent_root=root / "pi-agent",
                dsh_home=root / "dsh-home",
            )

            payload = recalc_dashboard(config, now=datetime(2026, 3, 4, 15, 0, tzinfo=timezone.utc))
            dataset = self._read_dataset_from_html(dashboard_path.read_text(encoding="utf-8"))

            self.assertFalse(payload["cost_complete"])
            self.assertEqual(payload["cost_status"], "partial")
            self.assertEqual(payload["pricing"]["warning_count"], 1)
            self.assertEqual(payload["pricing"]["warnings"], [{"provider": "codex", "model": "unknown-model"}])
            self.assertFalse(dataset["providers"]["combined"]["rows"][0]["cost_complete"])
            self.assertEqual(dataset["providers"]["combined"]["rows"][0]["cost_status"], "partial")

    def test_gpt6_rate_update_reprices_saved_usage_with_unchanged_override_version(self) -> None:
        old_rate_card = json.loads(json.dumps(BUILTIN_RATE_CARD))
        for provider in ("codex", "pi"):
            old_rate_card["providers"][provider].pop("gpt-6-astra")

        for delete_source in (False, True):
            with self.subTest(delete_source=delete_source), tempfile.TemporaryDirectory() as tmpdir:
                root = Path(tmpdir)
                dashboard_path = root / "index.html"
                dashboard_path.write_text(HTML_TEMPLATE, encoding="utf-8")
                pricing_file = root / "pricing.json"
                pricing_file.write_text('{"version":"unchanged-custom-version"}', encoding="utf-8")
                codex_root = root / "codex"
                session_file = codex_root / "2026" / "09" / "11" / "gpt6.jsonl"
                self._write_jsonl(
                    session_file,
                    [
                        {"type": "turn_context", "payload": {"model": "gpt-6-astra"}},
                        {
                            "type": "event_msg",
                            "payload": {
                                "type": "token_count",
                                "info": {
                                    "total_token_usage": {
                                        "input_tokens": 100,
                                        "cached_input_tokens": 60,
                                        "output_tokens": 10,
                                        "total_tokens": 110,
                                    }
                                },
                            },
                        },
                    ],
                )
                config = DashboardConfig(
                    host="127.0.0.1",
                    port=8765,
                    dashboard_html=dashboard_path,
                    sessions_root=codex_root,
                    claude_projects_root=root / "claude",
                    pi_agent_root=root / "pi",
                    dsh_home=root / "dsh",
                    pricing_file=pricing_file,
                    parse_cache_file=root / "history.json",
                )
                fixed_now = datetime(2026, 9, 12, 15, tzinfo=timezone.utc)
                with patch("dashboard_core.pricing.BUILTIN_RATE_CARD", old_rate_card):
                    before = recalc_dashboard(config, now=fixed_now)
                self.assertFalse(before["cost_complete"])
                self.assertEqual(before["total_cost_usd"], 0.0)

                if delete_source:
                    session_file.unlink()
                load_persistent_parse_caches(root / "empty-cache.json")
                after = recalc_dashboard(config, now=fixed_now)
                self.assertEqual(after["pricing"]["version"], before["pricing"]["version"])
                self.assertEqual(after["pricing"]["warnings"], [])
                self.assertTrue(after["cost_complete"])
                self.assertEqual(after["ytd_total_tokens"], before["ytd_total_tokens"])
                self.assertAlmostEqual(after["input_cost_usd"], 0.0004)
                self.assertAlmostEqual(after["cached_cost_usd"], 0.00006)
                self.assertAlmostEqual(after["output_cost_usd"], 0.0005)
                self.assertAlmostEqual(after["total_cost_usd"], 0.00096)
                dataset = self._read_dataset_from_html(dashboard_path.read_text(encoding="utf-8"))
                self.assertAlmostEqual(dataset["providers"]["combined"]["rows"][0]["total_cost_usd"], 0.00096)
                self.assertEqual(recalc_dashboard(config, now=fixed_now), after)

    def test_recalc_pipeline_adds_pi_provider_and_filters_provider_selector(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            root = Path(tmpdir)
            dashboard_path = root / "dashboard" / "index.html"
            dashboard_path.parent.mkdir(parents=True, exist_ok=True)
            dashboard_path.write_text(HTML_TEMPLATE, encoding="utf-8")

            codex_root = root / "codex"
            claude_root = root / "claude"
            pi_agent_root = root / "pi-agent"

            self._write_jsonl(
                codex_root / "2026" / "03" / "03" / "session-a.jsonl",
                [
                    {
                        "type": "event_msg",
                        "payload": {
                            "type": "token_count",
                            "info": {
                                "total_token_usage": {
                                    "input_tokens": 100,
                                    "cached_input_tokens": 17,
                                    "output_tokens": 20,
                                    "total_tokens": 120,
                                }
                            },
                        },
                    }
                ],
            )

            self._write_jsonl(
                pi_agent_root / "sessions" / "--Users-jwei--" / "2026-03-03T21-46-05-286Z_session-a.jsonl",
                [
                    {
                        "type": "session",
                        "id": "pi-session-a",
                        "timestamp": "2026-03-03T21:46:05.286Z",
                        "cwd": "/Users/jwei",
                    },
                    {
                        "type": "model_change",
                        "id": "model-a",
                        "timestamp": "2026-03-03T21:46:10.000Z",
                        "provider": "openai-codex",
                        "modelId": "gpt-5.4",
                    },
                    {
                        "type": "message",
                        "id": "assistant-a1",
                        "timestamp": "2026-03-03T21:46:54.632Z",
                        "message": {
                            "role": "assistant",
                            "usage": {
                                "input": 30,
                                "output": 3,
                                "cacheRead": 0,
                                "cacheWrite": 0,
                                "totalTokens": 33,
                            },
                        },
                    },
                ],
            )

            config = DashboardConfig(
                host="127.0.0.1",
                port=8765,
                dashboard_html=dashboard_path,
                sessions_root=codex_root,
                claude_projects_root=claude_root,
                pi_agent_root=pi_agent_root,
                dsh_home=root / "dsh-home",
            )
            fixed_now = datetime(2026, 3, 4, 15, 0, tzinfo=timezone.utc)

            recalc_dashboard(config, now=fixed_now)
            html = dashboard_path.read_text(encoding="utf-8")
            dataset = self._read_dataset_from_html(html)

            self.assertEqual(
                dataset["providers_available"],
                {"codex": True, "claude": False, "pi": True, "dsh": False, "combined": True},
            )
            self.assertEqual(
                self._accounting_rows(dataset["providers"]["pi"]["rows"]),
                [
                    {
                        "date": "2026-03-03",
                        "sessions": 1,
                        "input_tokens": 30,
                        "output_tokens": 3,
                        "cached_tokens": 0,
                        "total_tokens": 33,
                        "input_cost_usd": 0.000075,
                        "output_cost_usd": 0.000045,
                        "cached_cost_usd": 0.0,
                        "total_cost_usd": 0.00012,
                        "cost_complete": True,
                        "cost_status": "complete",
                        "breakdown_rows": [
                            {
                                "agent_cli": "pi",
                                "model": "gpt-5.4",
                                "sessions": 1,
                                "input_tokens": 30,
                                "output_tokens": 3,
                                "cached_tokens": 0,
                                "total_tokens": 33,
                                "input_cost_usd": 0.000075,
                                "output_cost_usd": 0.000045,
                                "cached_cost_usd": 0.0,
                                "total_cost_usd": 0.00012,
                                "cost_complete": True,
                                "cost_status": "complete",
                            }
                        ],
                    }
                ],
            )
            self.assertIn('<option value="combined">Combined</option>', html)
            self.assertIn('<option value="codex">Codex</option>', html)
            self.assertIn('<option value="pi">PI</option>', html)
            self.assertNotIn('<option value="claude">Claude</option>', html)


    def test_recalc_pipeline_adds_deepseek_harness_provider_and_combined_usage(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            root = Path(tmpdir)
            dashboard_path = root / "dashboard" / "index.html"
            dashboard_path.parent.mkdir(parents=True, exist_ok=True)
            dashboard_path.write_text(HTML_TEMPLATE, encoding="utf-8")
            dsh_home = root / "dsh-home"
            timestamp = int(datetime(2026, 3, 3, 21, 0, tzinfo=timezone.utc).timestamp() * 1000)
            self._write_jsonl(
                dsh_home / "sessions" / "--Users-jwei--" / "dsh-session-a" / "session.jsonl",
                [
                    {
                        "type": "session",
                        "version": 0,
                        "id": "dsh-session-a",
                        "createdAt": timestamp,
                    },
                    {
                        "type": "request/header",
                        "seq": 0,
                        "time": timestamp,
                        "data": {
                            "header": {
                                "config": {
                                    "provider": "openai-codex",
                                    "model": "gpt-5.4",
                                }
                            },
                            "reason": "initial",
                        },
                    },
                    {
                        "type": "assistant/message",
                        "seq": 1,
                        "time": timestamp,
                        "data": {
                            "turn": 1,
                            "step": 1,
                            "message": {"role": "assistant", "content": []},
                            "usage": {
                                "inputTokens": 30,
                                "outputTokens": 3,
                                "cacheReadTokens": 7,
                            },
                        },
                    },
                ],
            )

            config = DashboardConfig(
                host="127.0.0.1",
                port=8765,
                dashboard_html=dashboard_path,
                sessions_root=root / "codex",
                claude_projects_root=root / "claude",
                pi_agent_root=root / "pi-agent",
                dsh_home=dsh_home,
            )
            fixed_now = datetime(2026, 3, 4, 15, 0, tzinfo=timezone.utc)

            payload = recalc_dashboard(config, now=fixed_now)
            html = dashboard_path.read_text(encoding="utf-8")
            dataset = self._read_dataset_from_html(html)
            usage_day = datetime.fromtimestamp(timestamp / 1000, tz=timezone.utc).astimezone().date().isoformat()

            self.assertEqual(
                dataset["providers_available"],
                {"codex": False, "claude": False, "pi": False, "dsh": True, "combined": True},
            )
            self.assertEqual(payload["ytd_total_tokens"], 40)
            self.assertEqual(payload["providers"]["dsh"]["ytd_total_tokens"], 40)
            self.assertEqual(payload["providers"]["combined"]["ytd_total_tokens"], 40)
            self.assertEqual(dataset["paths"]["dsh_home"], "DSH local state")
            self.assertEqual(dataset["paths"]["dsh_sessions_root"], "DSH session logs")
            self.assertNotIn(str(root), json.dumps(dataset))
            self.assertEqual(
                self._accounting_rows(dataset["providers"]["dsh"]["rows"]),
                [
                    {
                        "date": usage_day,
                        "sessions": 1,
                        "input_tokens": 30,
                        "output_tokens": 3,
                        "cached_tokens": 7,
                        "total_tokens": 40,
                        "input_cost_usd": 0.000075,
                        "output_cost_usd": 0.000045,
                        "cached_cost_usd": 0.00000175,
                        "total_cost_usd": 0.00012175,
                        "cost_complete": True,
                        "cost_status": "complete",
                        "breakdown_rows": [
                            {
                                "agent_cli": "dsh",
                                "model": "gpt-5.4",
                                "sessions": 1,
                                "input_tokens": 30,
                                "output_tokens": 3,
                                "cached_tokens": 7,
                                "total_tokens": 40,
                                "input_cost_usd": 0.000075,
                                "output_cost_usd": 0.000045,
                                "cached_cost_usd": 0.00000175,
                                "total_cost_usd": 0.00012175,
                                "cost_complete": True,
                                "cost_status": "complete",
                            }
                        ],
                    }
                ],
            )
            self.assertIn('<option value="dsh">DeepSeek Harness</option>', html)
            self.assertNotIn('<option value="combined">Combined</option>', html)


if __name__ == "__main__":
    unittest.main()
