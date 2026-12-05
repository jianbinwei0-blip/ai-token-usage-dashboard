# Native metrics and account details

## Sub-features

Today/MTD tokens, estimated MTD cost, plan, weekly-only quota/reset countdown,
signed weekly outlook, credits, authoritative available resets, local
expiration/time-zone labels, explicit No expiration versus Not reported, and
incomplete/expired detail notes.

## How to get to it (user POV)

Click either compact wing to open details. Read token/cost and account sections;
resets are read-only and never consumed.

## Driving it with pstack island harness

Run start, doctor, bridge, native. pstack-collector-proof.json checks real
aggregation against the independent fixture ledger. The bridge baseline checks
six exact display fields plus four resets and distinct unknown/non-expiring
semantics. Native baseline captures the actual expanded view; preview can render
the same SwiftUI details offscreen while locked. Warning capture
adds stale, expired and incomplete reset details. Inspect dates and clipping in
expanded.png and expanded-preview.png; the native core suite covers date/DST
formatting. Require all bridge assertions and native smoke checks to pass.

For weekly outlook, `pstack-bridge-matrix.json` retains each normalized
subscription fixture and its packaged adapter payload. The baseline requires
`2680` → `1d 20h 40m`; `weeklyOutlookVariants` adds `-2680` → `-1d 20h 40m`,
`0` → `0m` (with quota still available), a first reading that yields a negative
forecast, and an untouched window with no numeric forecast but a daily quota
budget. Values must carry the fixture's exact reset epoch. Usage staleness alone
preserves the outlook; stale quota and a failed refresh suppress it even with
`2680` in the fixture. The replay ledger records the failed invocation. Missing
cache supplies no outlook.

Look for **Weekly outlook** (`usage-details-metric-weekly-outlook`) showing
**✅ On pace** beside `1d 20h 40m` in the baseline expanded capture, with the
duration aligned to the Weekly reset countdown. The note reads
"Estimated time from reset to runout." The first-reading outlook capture should
show **⚠️ At risk** beside `-21h 38m`, both in red, with the note
"Estimated time from runout to reset." Neither note repeats the duration.
The untouched window should show **📅 Daily budget** near `47.1% / day` with no
forecast.
In the warnings capture it should show **🕒 Stale quota** with no duration,
despite the fixture's forecast value. The driver checks each
`pstack-adapter.json` payload; visual review of the actual app captures is separate
from the bridge assertions. The negative and zero variants are replayed by the
bridge matrix.

## Gotchas

Subscription/cache values are synthetic at an existing production boundary,
not a live plan/credit lookup or proof of how recent pace is calculated. No
credentials or invoice validation. Display rounding is intentional (fixture MTD
cost displays $2 despite exact ledger spend $1.759); collector proof retains
the exact value. This is usage valuation, not a subscription charge.
Date/time-zone output is local to the current run.
