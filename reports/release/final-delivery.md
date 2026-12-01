# Final delivery review

Reviewed December 1, 2026, on `feature/final-demand-export`.

## Delivered phases

The branch contains separate audited commits for the release baseline, mining,
closure modeling, priority integration, dashboard verification and regression
audit. Real outputs cover all three members on the Dec 2023-Feb 2024 winter
history. Annual demand experiments remain a separate 366-day study.

The supplied `Urban_Service_Intelligence_Team11_ASBD_Mid_Report.pdf` is preserved
as an untracked input and is not staged. `AGENTS.md`, progress handoffs and other
local-only planning documents are ignored by Git. `main` was not merged.
The [baseline audit](phase1-baseline.md) lists the winter metrics and annual
forecast grain that the final submission should update from the mid-report.

## Evidence summary

- Ten shared contracts validate as real and schema-correct.
- Member 1 delivered category-level forecasts, the speedup chart and a separate
  366-day demand study. The winter forecast contract supplies 147 forecast rows.
- Member 2: real FP-Growth plus bounded Apriori parity, leakage-safe closure
  model selection, calibration, stability and window-compatible cohorts.
- Member 3 has 612 real priority units with validated Member 1 demand and Member 2
  closure overrides. The backtest compares four methods on two matched windows
  and retains the observed comparison over all 12 windows.
- Dashboard: 91 AppTests pass over all eight pages and real/fixture/empty states.
- All 157 tests in the local dashboard, demand contract, mining, handoff and
  priority batch passed with real artifacts available. Ruff and whitespace
  checks passed.

The isolated winter rebuild matched all ten contract tables, including both
matched backtest windows. Saved closure probabilities and demand metrics passed
independent checks, and the retained Spark demand model reloaded successfully.
Linux CI passed 289 tests on the backtest commit. The real 100,000-record sample
ETL test passed locally, and all 17 Member 1 Spark cases passed across two
Windows runs. The [regression audit](phase6-end-to-end.md) records the split
verification and CI's artifact-dependent skips.

The matched volume baseline led at k = 10, 25 and 50.
The two matched winter windows limit how broadly these results can be applied.

Phase receipts cover the [baseline](phase1-baseline.md),
[mining](phase2-mining.md), [closure](phase3-closure.md),
[priorities](phase4-priorities.md), [dashboard](phase5-dashboard.md) and
[regression](phase6-end-to-end.md). Generated logs are under
`artifacts/release/`, including `final-real-contract-tests.log`.
