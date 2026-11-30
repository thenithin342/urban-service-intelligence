# Final delivery review

Date: 2026-11-30. Branch: `feature/final-demand-export`.

## Delivered phases

The branch contains separate audited commits for the release baseline, mining,
closure modeling, priority integration, dashboard verification and regression
audit. Real outputs cover all three members on the Dec 2023-Feb 2024 winter
history. Annual demand experiments remain a separate 366-day study.

The supplied `Urban_Service_Intelligence_Team11_ASBD_Mid_Report.pdf` is preserved
as an untracked input and is not staged. `AGENTS.md`, progress handoffs and other
local-only planning documents are ignored by Git. `main` was not merged.

## Evidence summary

- Ten shared contracts validate as real and schema-correct.
- Member 2: real FP-Growth plus bounded Apriori parity, leakage-safe closure
  model selection, calibration, stability and window-compatible cohorts.
- Member 3: 612 real priority units with validated Member 1 demand and Member 2
  closure overrides; 12 observed rolling windows versus volume and random baselines.
- Dashboard: 91 AppTests pass over all eight pages and real/fixture/empty states.
- Focused Member 2/3 and handoff tests pass; Ruff and whitespace checks pass.

## Release gate remaining

The complete pytest invocation was attempted but the Spark-heavy batch stalled on
the native Windows host after its initial 22% progress; the failure produced no
assertion or traceback. One isolated Spark test passed in 24.74 seconds, and all
native production runs completed. Before merging, rerun `python -m pytest -q` on a
clean CI/Linux worker and confirm the full suite terminates. This is the only
open verification gate; no accuracy, causal, staffing or current-date forecast
claim is made.

Evidence is in `reports/release/phase1-baseline.md` through
`phase6-end-to-end.md`, with generated logs under `artifacts/release/`.
