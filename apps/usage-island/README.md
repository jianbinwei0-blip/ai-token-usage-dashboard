# AI Usage Island

A small native macOS companion for [AI Token Usage Dashboard](../../README.md), built with DynamicNotchKit. It reuses the repository's accounting and canonical formatter rather than adding a second set of token parsers or prices. SketchyBar is not required.

## Use

- Click either compact summary wing or the menu-bar chart icon to expand.
- **Command–Control–U (`⌃⌘U`)** toggles details globally. Click the same summary position again, click non-interactive text or empty space in the details, press **Escape**, or use the collapse button to return to compact mode. Refresh, Dashboard and More options keep their own actions.
- Right-click the menu-bar icon, or use **…** in the detail panel, for options.
- **Display** selects the main display automatically or a specific connected screen. A disconnected selection falls back to the main display.
- **Refresh** updates the view using the collector's five-minute cache. It does not force an extra collection.
- **Dashboard** opens the existing dashboard at http://127.0.0.1:8765.
- **Hide island** leaves the menu-bar control available. **Quit** stops the app.

Every display uses the same notch-style presentation at the top centre of the menu bar: Today and Week left occupy separate compact wings, and details expand below. A notched MacBook reserves its physical cutout; a non-notched display uses the library's virtual centre gap and menu-bar height instead of a floating pill. This is a centred overlay, not a system-reserved menu-bar item, so unusually long application menus or crowded status icons can overlap it. The island hides while locked or on an inactive user session, including when first launched while locked, and returns after unlock.

Details show plan, weekly remaining quota, weekly reset countdown, a recent-pace weekly outlook, credits, available resets and their expiration dates, Today/MTD tokens, estimated MTD cost, collection times, RAM and home-volume disk usage. The signed weekly outlook shows the estimated time to spare or time short of reset (for example, `1d 20h 40m` or `-1d 20h 40m`). The compact **Week left** wing shows ✅ time to spare, ⏳ no clear buffer, ⚠️ likely to run out before reset, 🧮 early estimate, 📅 daily budget, — no pace estimate, 🕒 stale quota, or ❔ forecast unavailable. Hover for the meaning, or expand to see the signed forecast or daily quota budget. An early estimate favors the most useful available span of quota use rather than extrapolating a short reading. Unavailable fields are not fabricated. Estimated cost is a usage valuation, not an extra subscription charge.

Reset expiration dates include the local time zone. Resets sharing an expiration are grouped; an explicit non-expiring reset shows **No expiration**, while missing dates show **Not reported**. The server's available count remains authoritative even when it supplies only part of the detail list. Cached or already-expired entries are labelled rather than silently treated as current. This display is read-only and never consumes a reset.

## Installed location

`~/Applications/AI Usage Island.app`

The app is locally ad-hoc signed, not Developer ID notarized. It does not require Accessibility, Screen Recording, or agent-hook installation. No telemetry is added.

The installer does not change login startup. To start the island automatically, add this app in macOS System Settings → General → Login Items. The web dashboard and tmux status integration remain independent. A legacy SketchyBar installation can be removed without affecting the island.

## Build, check, install

Requirements: macOS 14+, Swift 6 Command Line Tools or Xcode, Python 3, and the existing AI dashboard runtime. JetBrains Mono is used when installed, with native font fallback.

From the repository root:

```sh
cd apps/usage-island
./scripts/check.sh
./scripts/package.sh
./scripts/install.sh
```

Checks and builds first run `scripts/prepare-resources.sh`, which copies the repository's canonical formatter and shared settings reader into generated resources. Those copies are gitignored; the installed bundle includes them and does not need the checkout to read saved settings or cached metrics.

Quit the installed app before reinstalling. Arguments are validated before mutation; a staged candidate is verified before replacement, and copy/verification/promotion/launch failures roll back. Previous installed versions are retained under `~/Library/Application Support/AIUsageIsland/Backups/`. Installation does not reset usage history, saved settings or login startup.

`scripts/swift.sh` selects an installed SDK matching the current macOS major version, with `AI_USAGE_SDK` available as an override. On this machine it uses macOS 26.5 rather than the CLT's default macOS 27 SDK.

DynamicNotchKit is pinned and vendored at `cd0b3e52d537db115ad3a9d89601f20e0bee8d27`. Two small macro compatibility changes avoid requiring full Xcode. See `Vendor/DynamicNotchKit/UPSTREAM.md`. The MIT license is retained.

The native checks use a standalone executable because this CLT installation has neither XCTest nor Swift Testing. They exercise the real core module and subprocess runner, not copies of their implementation.

## Data and refresh ownership

- Saved settings: `~/Library/Application Support/ai-token-usage-dashboard/settings.json`, or explicit `AI_USAGE_SETTINGS_FILE`; environment overrides saved values, then defaults
- AI runtime: saved `runtime_dir`, else `~/.local/share/ai-token-usage-dashboard-daemon` when available, else the Documents checkout
- Shared display cache: `tmp/tmux_status.json` within that runtime
- Durable observed history: saved `history_file` / `AI_USAGE_HISTORY_FILE`, by default `~/Library/Application Support/ai-token-usage-dashboard/history.v1.json`; disposable cache cleanup does not remove it
- Prices: explicit/saved pricing first, then conventional local pricing files, then built-ins; an explicitly selected file is never replaced by discovery
- Formatter: repository-root `scripts/dashboard_core/tmux_status.py`, copied into the bundle at build time
- Resource formulas: bundled `Sources/UsageIslandApp/Resources/Bridge/status_resources.sh`; no runtime dependency on tmux or SketchyBar configuration

The app reads cached data immediately and invokes the existing collector every 30 seconds. That collector shares the same file lock and only recalculates on five-minute boundaries. Collection therefore continues without SketchyBar, while two running displays do not create two accounting pipelines. RAM refreshes every ten seconds; the resource helper caches disk usage for five minutes in this app's own cache directory.

The app preserves the formatter's weekly-only quota selection, credit rules, abbreviated numbers, model-specific quota fields and incomplete-pricing markers. Stale usage and stale account quotas are labelled separately. Helper failure retains prior values only with an explicit warning. Timeouts terminate the collector process group.

Reset details require subscription snapshot schema v3. If using a separate background runtime, deploy the matching `scripts/dashboard_core/chatgpt_subscription.py` and `scripts/render_tmux_status.py` updates there as well, preserving its caches and pricing. The next collection upgrades older snapshots; a failed lookup retains cached counts without inventing expiration dates.

The runtime is outside Documents to support locked-session access. The installed app bundles its adapter and formatter and does not depend on the source checkout or a running tmux session. If the daemon runtime is absent, the adapter can fall back to the existing Documents dashboard checkout, with that location's usual macOS access limitations.

Overrides include `AI_USAGE_DASHBOARD_DIR`, `AI_USAGE_DASHBOARD_URL`, `AI_USAGE_CACHE_FILE`, `AI_USAGE_PYTHON`, and developer-only `AI_USAGE_BRIDGE_DIR`. Finder does not inherit arbitrary shell exports: use saved settings for identical Finder/terminal behavior. Open Dashboard resolves the shared validated local URL, including custom ports. Cost sources expands the same scoped native/derived/unpriced coverage as the web and terminal explanation. Older display snapshots can report unavailable coverage until refreshed.

See [shared configuration and durable history](../../docs/configuration-and-history.md) for settings schema, non-destructive migration, backup/restore, read-only `scripts/usage_doctor.py`, and runtime-drift guidance.

## Diagnostics and UI smoke checks

Presentation state: `~/Library/Caches/AIUsageIsland/presentation.json`. It records status, display selection, the notch presentation style, whether a physical notch is present, and the registered shortcut's name/key code/modifiers, not transcripts or credentials.

```sh
./scripts/smoke.sh
```

The opt-in smoke check restarts only this app, tests notch-style compact/expanded presentation and top-centre anchoring on every connected display, keyboard focus, same-position summary expand/collapse, detail-text/background click collapse, button-action preservation, Escape, and hide/show. It returns to the original display and leaves the app compact, including after a failed check. It captures only the app's own views, not the desktop. It also renders an offscreen expanded-view preview without creating a window or changing focus. While locked, it verifies cache loading and hidden-window privacy and explicitly records interactive checks as skipped. Screenshots can contain usage amounts, so `.artifacts/` is gitignored.

See `VALIDATION.md` for the checks performed and remaining limitations.

## Source map

- `Sources/UsageIslandCore/`: bridge contract, freshness and subprocess lifecycle
- `Sources/UsageIslandApp/`: SwiftUI views, AppKit controller, global shortcut and refresh loops
- `Sources/UsageIslandApp/Resources/Bridge/`: Python adapter, system-resource helper and generated canonical formatter
- `Tests/`: native and Python checks
- `packaging/`, `scripts/`: reproducible local packaging, signing and installation
