# AI Token Usage Dashboard

A local HTML dashboard for multi-provider AI token usage that auto-recalculates on refresh from local session data.
Supports Codex, Claude, PI Coding Agent, and DeepSeek Harness.

## Dashboard Screenshot

![AI Token Usage Dashboard](docs/images/dashboard-screenshot.png)

## Features

- Provider toggle filtered to providers present on the system (`Combined`, `Codex`, `Claude`, `PI`, `DeepSeek Harness`)
- Range-aware stats cards for total, days, sessions, highest day, explicit input/output/total token totals, and cost totals
- Today + calendar-week rollups
- Activity Rhythm heatmap + time-of-day summary for the selected provider and date range
- Daily breakdown table with sessions, input, output, cached, total token, and total cost columns
- Range-scoped breakdown table grouped by `Agent CLI` + `Model`, including cost totals
- Day → model cost investigation, followed by anonymous PI project → session details; unsupported/legacy usage remains visible and reconciled
- Expandable native/rate-card/unpriced coverage and matched-period model/CLI change drivers
- Horizontal bar chart (with rank, total tokens, and session count) above the table
- Auto-recalc on browser refresh and every 5 minutes via the same local HTTP origin, with a 20-second deadline, bounded retries and a visible Retry action
- Current-local-day calendar presets, including genuinely empty current periods; All Available keeps the observed-history range
- Shared saved settings, a read-only setup doctor, and validated durable-history migration/export/restore
- Compact tmux status rendering for Today/MTD total tokens, MTD cost, and ChatGPT subscription quota/reset information via `scripts/render_tmux_status.py`, aligned to 5-minute refresh boundaries
- Codex weekly quota overview on the dashboard and Usage Island with a shared, signed minute-level forecast through reset
- Native macOS Usage Island with compact/expanded layouts, quota/credits, token and cost totals, refresh status, RAM and disk, powered by the same collector and formatter

## Project Structure

- `dashboard/index.html`: Dashboard UI
- `apps/usage-island/`: Native macOS DynamicNotchKit app, bundled adapter, checks and packaging scripts
- `scripts/ai_usage_recalc_server.py`: Thin local HTTP recalc service (`/health`, `/recalc`)
- `scripts/dashboard_core/config.py`: Runtime config/env resolution
- `scripts/dashboard_core/chatgpt_subscription.py`: Credential-safe Codex app-server adapter for ChatGPT plan and quota data
- `scripts/dashboard_core/collectors.py`: Codex/Claude/PI/DeepSeek Harness usage ingestion
- `scripts/dashboard_core/aggregation.py`: Daily aggregation + date window logic
- `scripts/dashboard_core/render.py`: HTML rewrite + dataset injection
- `scripts/dashboard_core/pipeline.py`: End-to-end recalc orchestration
- `scripts/dashboard_core/pricing.py`: Built-in rate card + optional pricing override loader
- `scripts/dashboard_core/tmux_status.py`: Compact status snapshot + string formatting helpers for tmux
- `scripts/render_tmux_status.py`: Cache-aware tmux status renderer that refreshes dashboard data on demand
- `scripts/run_local.sh`: Convenience launcher for local development
- `scripts/tests/test_harness_contracts.py`: Deterministic pipeline/harness invariants
- `launchd/*.plist.example`: Optional macOS LaunchAgent template
- `docs/harness-engineering-adoption.md`: Harness-engineering rationale + validation loop

## Requirements

- macOS or Linux
- Python 3.9+
- Local Codex session logs in `~/.codex/sessions`
- Codex CLI signed in with ChatGPT for subscription quota display (optional; token and cost status still works without it)
- Local Claude project logs in `~/.claude/projects` (optional; dashboard still works without Claude data)
- Local PI agent state in `~/.pi/agent` (optional; dashboard still works without PI data)
- Local DeepSeek Harness state in `~/.dsh` (optional; dashboard still works without DSH data)
- For compressed DSH logs: Python 3.14+ with `compression.zstd`, a `zstd` executable, or Node.js 22+ (a normal DSH installation already requires Node.js)

## Quick Start

1. Start the local recalc service:

```bash
cd /path/to/ai-token-usage-dashboard
chmod +x scripts/run_local.sh
./scripts/run_local.sh
```

2. Open the dashboard:

```bash
open http://127.0.0.1:8765/
```

3. Refresh the page.
   - On refresh, the dashboard calls `/recalc` on the same localhost server
   - By default, the service rewrites `tmp/index.runtime.html` (untracked), so git-tracked `dashboard/index.html` stays unchanged
   - The page reloads with fresh values after recalc completes

## Configuration

Saved settings and environment overrides are shared by the web launcher, tmux collector and Finder-launched island. Explicit environment values take precedence over saved settings, then defaults. See [configuration and durable history](docs/configuration-and-history.md) for the version 1 schema, locations, migration, backups and recovery.

Environment variables:

- `AI_USAGE_SETTINGS_FILE` (optional explicit versioned settings file; invalid or missing explicit files fail closed)
- `AI_USAGE_DASHBOARD_DIR` (effective runtime directory)
- `AI_USAGE_DASHBOARD_URL` (local browser destination; otherwise follows the saved URL and explicit server host/port)
- `AI_USAGE_HISTORY_FILE` (durable observed-history file; defaults to the platform user-data directory, separate from disposable runtime output)

- `AI_USAGE_SERVER_HOST` (default: `127.0.0.1`)
- `AI_USAGE_SERVER_PORT` (default: `8765`)
- `AI_USAGE_CODEX_SESSIONS_ROOT` (default: `~/.codex/sessions`)
- `AI_USAGE_CLAUDE_PROJECTS_ROOT` (default: `~/.claude/projects`)
- `AI_USAGE_PI_AGENT_ROOT` (default: `~/.pi/agent`)
- `AI_USAGE_DSH_HOME` (default: `~/.dsh`; sessions are read from its `sessions` directory)
- `AI_USAGE_ZSTD_BIN` (optional path to a `zstd` executable used when Python lacks `compression.zstd`; common Homebrew paths and Node.js are automatic fallbacks)
- `AI_USAGE_DASHBOARD_HTML` (default via `scripts/run_local.sh`: `<repo>/tmp/index.runtime.html`, seeded from `<repo>/dashboard/index.html`)
- `AI_USAGE_PRICING_FILE` (optional JSON rate-card override file merged over the built-in pricing table)
- `AI_USAGE_PARSE_CACHE_FILE` (deprecated explicit history-path alias; retained for isolated runs and compatibility, but `AI_USAGE_HISTORY_FILE` wins if both are set)
- `AI_USAGE_RECALC_LOG_FILE` (optional JSONL file for persistent `/recalc` timing/error logs; default: `<repo>/tmp/recalc_timings.jsonl`)
- `AI_USAGE_CHATGPT_USAGE` (`auto` or `off`; default: `auto`)
- `AI_USAGE_CODEX_BIN` (Codex executable used for the app-server account API; default: `codex`)
- `AI_USAGE_CHATGPT_TIMEOUT_SECONDS` (overall account/quota request timeout; default: `3`)

## Model Pricing

The built-in rate card was verified against official sources on **October 1, 2026**. Rates are pinned to this verification date, not fetched automatically:

- [OpenAI pricing](https://developers.openai.com/api/docs/pricing): GPT-6 Astra, GPT-6 Sol, GPT-6.1 Sol, GPT-6 Luna, and GPT-5.6 Sol/Terra/Luna, using Standard short-context rates. For example, GPT-6.1 Sol costs $2 input, $10 output, $0.10 cache reads, and $2.50 cache writes per million tokens. Astra remains $10 / $50 / $1 / $12.50, respectively.
- [Claude pricing](https://platform.claude.com/docs/en/about-claude/pricing): Fable 5/5.1, Opus 5/5.5, Sonnet 5/5.5, Haiku 4.5, and explicit Opus 4.5–4.8 rates. Cache writes use the standard 5-minute TTL; 1-hour writes are not inferred.
- [DeepSeek pricing](https://api-docs.deepseek.com/quick_start/pricing): `deepseek-flash` and its `deepseek-v4-flash`/`deepseek-v4-flash-vision-exp` aliases cost **$0.30 input, $1.20 output, and $0.006 cache reads** per million tokens at peak rates. `deepseek-v4-pro` costs $1.32 / $3.96 / $0.044, respectively. Cache writes use the cache-miss input rate, without an extra write premium. The [September 10 changelog](https://api-docs.deepseek.com/updates) confirms that legacy Flash aliases now route to V4.1 Flash.

DeepSeek off-peak rates are **half** the peak rates. Peak hours are 01:00–04:00 and 06:00–10:00 UTC on weekdays, excluding Chinese public holidays. The static rate card uses peak rates as a conservative estimate; it does not reconstruct hourly discounts, holidays, or historical price changes.

OpenAI's current GPT-5.6 Sol promotional rates are guaranteed at least through November 21, 2026 and should be rechecked afterward.

Native session costs and explicit pricing-file overrides retain precedence. OpenAI rates apply to Codex and PI, with DSH using the same fallback rates. Derived costs are estimates, not invoices: they do not infer long-context premiums (over 272K input tokens per request), Batch/Flex discounts, Fast/Ultrafast mode, regional uplifts, or historical rate changes from session totals. Unlisted legacy families may still use the existing coarse fallback rates; this is not an exhaustive model catalog.

Pricing changes invalidate saved derived Codex costs on the next recalculation, including retained history whose source logs have been deleted, even when a pricing override keeps the same version.

## Weekly quota outlook

The dashboard shows live Codex weekly subscription quota separately from the token report’s calendar weeks and filters. In Usage Island, the compact Week left indicator shows the forecast status and the expanded view shows the same minute-level outlook as the dashboard.

**Weekly outlook** is the estimated run-out time minus the reset time at your recent pace. If the reset is in `3d 22h 49m`, `1d 20h 40m` means that much estimated time to spare and `-1d 20h 40m` means that much time short. `0m` means no clear buffer. This is an estimate from measured quota changes, not a token-count conversion or quota that carries over.

A measured forecast uses at least six hours and two percentage points of observed use from the last three days of the current quota window. Before that, a labeled **Early estimate** can use the best available evidence: recent readings, quota used so far this week, or readings from the last completed window for the same account. It prefers evidence meeting the six-hour/two-point threshold, then a longer span, rather than extrapolating a small drop over a few minutes. An observed refill clears the earlier pace and prevents estimating from the start of that week. A reset is never counted as usage.

Without a measurable pace and with at least a day before reset, both surfaces show a **Daily budget**: the share of the full weekly allowance to spend per day if you spread the remaining quota evenly. It is a planning target, not a forecast. Stale, exhausted, or expired quota never shows a forecast or daily budget.

The two surfaces share Codex quota lookups on five-minute boundaries. Quota history is held locally in `tmp/chatgpt_quota.v1.*.json` under the shared runtime, separate from retained token history. Turn quota lookup off with `AI_USAGE_CHATGPT_USAGE=off`.

## Tmux Status Line

You can surface a compact AI usage pulse directly in tmux.

Compact ChatGPT subscription format at the recommended 96-character budget:

```text
GPT Pro · Weekly 61% left ↻2d 17h 39m · Today 13.3M · MTD 934.7M · $753 · 15:04 → 15:05
```

Where:
- `GPT Pro` is the detected ChatGPT plan; it is omitted for API-key, Bedrock, signed-out, or disabled account usage
- `Weekly` (or `7d` at narrower widths) is the weekly Codex quota, expressed as percent remaining; retired five-hour quota data is omitted, including legacy and inferred cache entries
- `↻` shows how long remains until each quota resets, using compact days, hours, and minutes such as `2d 17h 39m`, `4h 55m`, or `42m`; zero-value units are omitted, and resets less than one minute away show `now`
- the weekly reset countdown remains visible in the normal 96-character presentation; very narrow widths fall back to the quota's percent remaining
- `Today` and `MTD` are total tokens across the selected local scope; the default `combined` scope includes Codex, Claude, PI, and DeepSeek Harness, while input/output details are intentionally omitted
- the amount after the MTD token total is the locally derived month-to-date cost estimate, not an additional ChatGPT subscription charge
- middle dots consistently separate plan, quota, token, and cost values
- healthy status text is omitted; `partial`, `stale`, or `error` appears only when attention is needed
- `partial` and the cost's `*` reflect incomplete pricing in the selected provider and date range; warnings from older usage, future-dated usage, or currently native-priced models do not affect the displayed range

### How it works

- tmux redraws the status every few seconds
- `scripts/render_tmux_status.py` only recalculates when crossing a 5-minute boundary (`:00`, `:05`, `:10`, ...)
- in `auto` mode, the renderer uses the stable Codex app-server `account/read` and `account/rateLimits/read` methods; it never reads OAuth credentials directly
- the status renderer caches normalized local metrics and quota data in `tmp/tmux_status.json`
- a quota request has a hard timeout; the last successful quota remains visible as stale data without breaking token/cost status
- a more constrained named model quota is added only when it is tighter than the general Codex quota
- if neither provider data nor a usable ChatGPT quota is available, it falls back to `AI unavailable`

### Toggle in tmux

The tmux config supports enabling/disabling the AI segment with a user option and key binding:

- `set -g @ai_token_usage_status 1` → enabled
- `set -g @ai_token_usage_status 0` → disabled
- `Prefix + A` toggles it live

Example command to preview the segment outside tmux:

```bash
python3 scripts/render_tmux_status.py --refresh-interval-minutes 5 --max-width 96
```

Disable ChatGPT account lookups while retaining total tokens and MTD cost:

```bash
python3 scripts/render_tmux_status.py --chatgpt-usage off --max-width 96
```

Show only native DeepSeek Harness usage:

```bash
python3 scripts/render_tmux_status.py --scope dsh --chatgpt-usage off --max-width 96
```

## Native macOS Usage Island

[AI Usage Island](apps/usage-island/README.md) provides the same native top-centre, menu-bar-height notch-style summary on external displays and supported MacBooks, preserving the physical cutout when present. Click to expand Today/MTD tokens, estimated cost, plan/quota/weekly reset, credits, available resets with expiration dates, and system-resource details. Command–Control–U toggles details; Escape collapses them.

From the repository root:

```bash
cd apps/usage-island
./scripts/check.sh
./scripts/package.sh
./scripts/install.sh
```

The app requires macOS 14+, Swift 6 build tools and Python 3. It bundles this repository's canonical formatter at build time and uses the existing five-minute collector cache and lock. It can refresh independently of tmux and has no SketchyBar dependency. Its installer leaves login startup opt-in.

Build outputs and local usage screenshots are ignored and must not be committed. See the [app README](apps/usage-island/README.md) for display selection, SDK setup, runtime paths and diagnostics.

## Optional: Run as LaunchAgent (macOS)

1. Copy and edit the template:

```bash
cp launchd/com.user.ai-token-usage-dashboard-recalc.plist.example \
  ~/Library/LaunchAgents/com.user.ai-token-usage-dashboard-recalc.plist
```

2. Replace placeholder absolute paths.

3. Load it:

```bash
launchctl bootstrap gui/$(id -u) ~/Library/LaunchAgents/com.user.ai-token-usage-dashboard-recalc.plist
launchctl kickstart -k gui/$(id -u)/com.user.ai-token-usage-dashboard-recalc
```

4. Verify:

```bash
curl http://127.0.0.1:8765/health
```

## Notes

- The dashboard is designed for local use and reads local session logs from Codex, Claude, PI, and DeepSeek Harness when present.
- Daily rows in the injected dataset include `sessions`, `input_tokens`, `output_tokens`, `cached_tokens`, `total_tokens`, `input_cost_usd`, `output_cost_usd`, `cached_cost_usd`, `total_cost_usd`, `cost_complete`, and `breakdown_rows` grouped by `(agent_cli, model)`.
- A built-in versioned pricing table is used for derived costs and can be overridden via `AI_USAGE_PRICING_FILE`. DSH first checks a `dsh` rate-card entry, then reuses known PI, Claude, or Codex model-family rates; an unmapped DSH model is reported as partial cost rather than trusted zero.
- Codex usage accounts for cumulative `token_count` deltas at each event's effective local date/hour and active model, with duplicate-snapshot, reset and last-usage fallback handling. Its `input_tokens` already includes `cached_input_tokens`, so only `max(input_tokens - cached_input_tokens, 0)` is billed at the uncached rate; cached tokens are billed once. Retained pre-event-accounting records without source logs stay in their original buckets with a coverage warning; accurate allocation cannot be reconstructed from a single old total.
- ChatGPT subscription status is fetched through the Codex app server, and only normalized plan/quota/reset/credit metadata is cached. Subscription schema v3 includes available reset counts and grouped expiration timestamps for the native island. The server's count remains authoritative when detail rows are capped; missing dates and explicitly non-expiring credits remain distinct. Email addresses, account IDs, OAuth tokens, opaque reset-credit IDs, and backend reset titles/descriptions are not persisted by the dashboard.
- Claude request usage is deduplicated by `(sessionId, requestId)`, keeps the highest observed token values for the request, computes `cached_tokens = cache_creation_input_tokens + cache_read_input_tokens`, and derives cost from the model rate card.
- Claude-style context attribution is extracted when transcript events expose it: Skills from `<command-message>` slash commands, Agents/Subagents from `Agent`/`Task` tool calls, MCP servers from `mcp__server__method` tools, Tools from `tool_use` blocks, and Plugins / Extensions from namespaced slash commands plus plugin/extension metadata or tool namespaces. Attribution token/cost shares are estimated from the session totals for matching transcript events.
- PI usage is read from `~/.pi/agent/sessions/**/*.jsonl`, tracks the active model via `model_change` events, computes `cached_tokens = cacheRead + cacheWrite`, prefers native `message.usage.cost.*` when present, and resumes parsing from the last verified byte offset when a session log grows append-only.
- DeepSeek Harness usage is read from `$DSH_HOME/sessions/**/session.jsonl.zstd` or uncompressed `session.jsonl`. The collector excludes inherited fork seed prefixes, follows `request/header` provider/model changes, uses the final provider-reported usage per `(turn, step)` without double-counting its earlier usage chunk, retains usage-only interrupted steps, includes persisted `compaction/summary` model calls, and computes `cached_tokens = cacheReadTokens + cacheWriteTokens`. Only calls whose provider usage is persisted can be counted; current DSH title-generation records describe the request but do not persist its usage result.
- Once a Codex, Claude, PI, or DSH session has been observed, its usage remains in durable history if the source log is deleted. The default location migrates the old runtime parse history by validated copy, leaving the original and a backup intact. Corrupt/incompatible history stops recalculation instead of overwriting it with a partial scan. Use `scripts/usage_history.py` for validation, export and explicit backed-up restore; never remove history to clear a disposable cache. Sessions deleted before first observation cannot be recovered.
- PI project/session labels are anonymous stable local identifiers, derived from session identity and cwd without publishing raw project paths, transcripts or session IDs. Historical rows without metadata and other collectors remain Unassigned / legacy. Session counts are session-days across daily ranges, not globally unique sessions.
- Cost-source coverage is computed from canonical contributions, scoped to the selected provider/date range. PI native and derived usage remain separate even for the same model/day. Use the web cost explanation, island Cost sources disclosure, or `scripts/render_tmux_status.py --explain-cost` (with the usual source/account options) for provenance.
- The HTTP service rejects unknown Host and cross-origin requests; it is a loopback-local utility, not an authenticated remote service. All collection surfaces share a durable-history lock and write snapshots atomically. The tracked starter is empty, not a personal usage snapshot.
- Unmapped provider/model pricing is surfaced as partial cost in the API/UI instead of silently treated as trusted zero cost.
- `/recalc` responses expose `Server-Timing` headers and `timings_ms` in the JSON payload, and the dashboard hero shows the latest refresh timing summary for quick diagnosis.
- No third-party services are required.

## Validation

Run the full local harness checks:

```bash
python3 -m unittest discover -s scripts/tests
node --test scripts/tests/dashboard_client.test.cjs
```

`.github/workflows/verify.yml` runs Python 3.9/3.14 contracts, JavaScript regressions, verification-helper tests, isolated browser/API/CLI/history flows, and macOS bridge/installer/Swift/build checks. GUI, live account, sleep/wake and real installation journeys remain separate from these gates.

For the native macOS app, also run:

```bash
apps/usage-island/scripts/check.sh
```

### User-flow verification with Pi

The repository includes two [project verification skills](.pi/skills/README.md):

- [pstack-verify-ai-token-usage-dashboard](.pi/skills/pstack-verify-ai-token-usage-dashboard/SKILL.md) drives the web UI, recalc API, retained history and tmux formatter with isolated synthetic data.
- [pstack-verify-usage-island](.pi/skills/pstack-verify-usage-island/SKILL.md) checks the native app, packaged adapter, account-display fixtures and native mouse/Escape flows. Full input proof requires an unlocked macOS session; a locked-session preview verifies rendering and hidden startup only.

In Pi, run `/reload`, then invoke the matching `/skill:pstack-verify-...` command.
Run both skills for shared collector, formatter, pricing or account-contract changes.
Each skill also documents shell commands that work without Pi or a pstack installation.

Skill definitions, feature recipes, helpers and tests under `.pi/skills/` are shared
source. Other `.pi/` content stays ignored by default, including task state and
local QA evidence. Verification run data and reports remain under ignored `tmp/`;
never commit personal usage captures, caches, app bundles or run records.

## Use as a Codex Skill

This repo is skill-ready and includes:
- `SKILL.md` (trigger metadata + workflow instructions)
- `agents/openai.yaml` (skill UI metadata)

### Local install (from filesystem)

```bash
mkdir -p ~/.codex/skills
ln -sfn /absolute/path/to/ai-token-usage-dashboard \
  ~/.codex/skills/ai-token-usage-dashboard
```

Restart Codex after installation.

### Invoke in Codex

Ask with the skill name, for example:

```text
Use $ai-token-usage-dashboard to recalc and update my usage dashboard.
```
