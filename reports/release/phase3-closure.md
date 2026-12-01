# Closure modeling completion audit

Date: 2026-11-30. Input: the verified Member 1 winter history Parquet, covering
2023-12-01 through 2024-02-29 (799,439 rows, 799,439 distinct complaint keys).
The native Spark run used `configs/history.yaml`, Spark 3.5.3 and the v2
closure semantics documented in `docs/member2/semantics.md`.

## Published outputs

The run produced contract-valid `resolution_summary`, `closure_model_comparison`,
`closure_cohort_predictions`, and `test_predictions` outputs. The eligible label
population is 799,062 rows; 377 negative-duration rows are excluded. The
chronological fit window is 2023-12-01 through 2024-01-10, validation is
2024-01-18 through 2024-01-24, and the final test window is 2024-02-01 through
2024-02-29. The seven-day label embargo is seven days before both validation and
test, so the saved leakage receipt reports mature fitting labels.

The selected model is `asof_category_rate`. On the final test rows it has
PR-AUC 0.9881, ROC-AUC 0.9494, Brier score 0.07090 and ECE 0.00821. Its
validation Brier score is 0.06765, narrowly below `category_rate` (0.06773),
logistic regression (0.06869), gradient boosting (0.07298), and the prior
baseline (0.15810). The selected model's cohort error is 8.43 expected-open
complaints per cohort (14.66 for cohorts with at least 30 complaints), with
936.12 total-open-count bias.

Cohorts contain 2,938 borough/category/window rows and reconcile to all 240,229
test predictions. They use disjoint seven-day windows anchored at the test end;
the earliest window may be partial. `expected_open_after_7d` is explicitly the
expected nonclosure at complaint age seven days, not the unresolved backlog at a
single current scoring timestamp. Small-sample cohorts are retained and flagged
(1,937 rows / 14,984 complaints).

## Verification

- `run_member2_audit.py --config configs/history.yaml` exited 0. It audited all
  799,439 input rows; the deterministic 20,000-row Spark/pandas consistency
  sample matched for flags, resolution states, labels and summaries. The
  Member 1 `flag_overlap` cross-check also matched.
- `run_member2_evaluation.py --config configs/history.yaml` exited 0. Every
  required contract had no validation problems; duplicate keys were zero;
  training ended before the test window; forbidden features were empty; train/test
  key overlap was zero; cohort counts matched test rows; and Spark/pandas basket
  regression was exact.
- Focused closure tests: 11 passed. Ruff and whitespace checks passed for the
  changed source, script and test files.

## Corrections and limitations

The prior implementation allowed a validation label mean to leak into the
as-of fallback and reported overlapping/backward cohorts. It now uses a fixed
0.5 fallback, applies the validation embargo, emits disjoint H-day windows and
records maturity and cutoff metadata. The annual demand study remains separate;
this closure result is a Dec 2023-Feb 2024 winter evaluation. Category-level
priority integration is a subsequent phase, and small cohorts should not be
interpreted as stable per-category estimates.

Evidence: `artifacts/release/phase3-closure.log`,
`artifacts/release/phase3-input-audit.log`,
`artifacts/release/phase3-evaluation.log`,
`artifacts/member2/resolution/resolution_metrics.json`,
`artifacts/member2/evaluation/evaluation.json`.
