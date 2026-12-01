# End-to-end regression audit

Date: 2026-11-30. This phase checked the frozen Phase 1-5 branch and all
published real artifacts.

## Passing gates

- `scripts/check_outputs.py --json`: exit 0; all ten shared contracts are real,
  present and valid (the three expected partial-week mining warnings are not
  failures).
- Dashboard AppTest suite: 91 passed, including all eight pages, real outputs,
  fixture and empty states, filters, provenance, and artifact-only reads.
- Member 2 closure focused suite: 11 passed.
- Member 1/Member 3 handoff plus Member 3 priority unit suite: 35 passed.
- The first isolated Member 1 Spark test (`test_verify_inputs_reconciles`)
  passed in 24.74 seconds, including a real Spark worker.
- Focused Ruff checks and `git diff --check` passed.

## Full regression rerun

The initial quiet Windows pytest run was interrupted after output stopped at
22%. The verbose run exposed Spark's progress and passed the real 100,000-record
ETL case before it was interrupted. It also exposed two failures. The handoff
assertion expected 108 rows before the matched backtest added six rows. The
preprocessing ablation test encountered a Spark Python worker connection timeout.
The updated handoff assertion passed with real artifacts. The shared Member 1
Spark fixture now materializes its input once before the repeated ML fits.
Sixteen Member 1 Spark tests passed in the module rerun, including the ablation
case. The seventeenth passed in a separate invocation after the module run ended.
Windows results are drawn from these split runs.

[Linux CI on the backtest commit](https://github.com/thenithin342/urban-service-intelligence/actions/runs/46352662493)
passed with 289 tests. The clean checkout skipped 37 artifact-dependent tests
and deselected the real-sample ETL case. The focused local handoff and priority
suite passed 38 tests against real artifacts, and an AppTest interaction
confirmed the dashboard's matched and full observed comparisons.

## Saved model checks

All five saved closure models reloaded and reproduced their probabilities on
240,229 held-out records. Brier score, PR-AUC and ROC-AUC matched independent
calculations for each model. The saved Spark random forest reloaded and
scored 147 final-origin feature rows with finite predictions. Independent
calculations of MAE, RMSE and WAPE matched 14,994 held-out demand predictions
across six models and two splits.

## Isolated winter reproduction

The rebuild used the verified Dec 2023–Feb 2024 raw snapshot and fresh output
directories. It ran historical ETL, analytics and clustering, category demand
training and export, mining, closure modeling, the Member 2 audit and evaluation,
and priority scoring. The exporter first stopped because the isolated root
needed a copy of the demand producer source. Export passed its provenance check
after the exact source file used for training was placed in the scratch root.

The cleaned data matched the original manifest hash, all 91 daily counts and
799,439 records. The cross-member pairwise flag audit passed. Strict checking
accepted all ten real contracts. Independent comparison matched the contract
rows in both runs, including 612 priority scores and 114 backtest rows. The
comparison excluded mining runtimes and allowed a numerical tolerance of
`1e-9` for floating point results. All eight dashboard pages also rendered
against the isolated outputs with fixture fallback disabled.

Evidence: `artifacts/release/phase6-full-pytest.log`,
`artifacts/release/phase6-spark-pytest.log`,
`artifacts/release/phase6-unit-pytest.log`,
`artifacts/release/phase5-output-check.log`,
`artifacts/release/full-verification.log`,
`artifacts/release/windows-spark-rerun.log`,
`artifacts/release/windows-spark-last-test.log`,
`artifacts/release/saved-model-verification.log`,
`artifacts/release/isolated-verification.log`, and
`artifacts/release/isolated-output-parity.log`.

## December 1 follow-up audit

The rerun started from `742b01d` and used separate output directories. The
live historical downloader verified 9,567 records for December 1, 2023, which
historical ETL reconciled. The 91-day rebuild used the existing checksummed
winter snapshot. Two live attempts to refresh the 100,000-row sample returned
HTTP 503 after retries, including a run with smaller pages. The checksum-verified
archived CSV passed sample ETL with 100,000 output rows. Every row retained the
manifest's October 14, 2026 UTC acquisition date.

### Confirmed bugs and fixes

| Reproduction | Repair | Regression evidence |
| --- | --- | --- |
| Normal sample ETL passed no acquisition date to the cleaner, which defaulted to the run date. | Verify the matching CSV's SHA-256 and pass the manifest's UTC date. Keep the explicit date override. | Date-boundary, override and checksum-mismatch CLI tests passed. Replayed Parquet and the quality report agree with the archived manifest. |
| Demand export with a data-only `--root` tried to hash a missing `src/modeling/demand.py` under that root. | Hash the loaded demand module. Resolve data and contract paths against `--root`. | The stale-producer test rejected a mismatched hash. Fresh training outputs published 147 forecasts and six metric rows to a data-only directory. |
| A closure group without history produced `NaN` at zero smoothing because it divided by zero. | Use the global as-of rate when there is no group history, and keep the configured prior when there is no global history. Reject negative or non-finite smoothing values. | Strict fallback assertions passed. The real sample trained and exported all five models at zero smoothing. The sample retains its documented zero-embargo setting. |

Ruff and whitespace checks passed. The focused fix batch passed 45 tests, and
the local Member 1 to Member 3 handoff batch passed all ten tests.
[Linux CI on the fixed code](https://github.com/thenithin342/urban-service-intelligence/actions/runs/46589553540)
passed 292 tests. It skipped 37 artifact-dependent tests and deselected the
100,000-row sample case. The local artifact tests and archived sample ETL
covered those data paths.

### Rebuild and readback

- The winter rerun processed 799,439 records and reconciled all 91 daily counts.
  It ran analytics and clustering, demand training and export, mining, closure
  training and evaluation, and priority scoring. The cross-member flag and
  Spark/Pandas checks passed.
- Strict validation accepted all ten real contract tables. The rebuilt rows
  matched the previous run, with a floating-point tolerance of `1e-9` and
  mining runtimes excluded. Priorities included 612 scores and 114 backtest rows.
- All five rebuilt closure models reloaded and matched saved probabilities and
  metrics on 240,229 test records. The demand audit checked 14,994 held-out
  predictions, five metric tables, 21 handoff rows, a retained Spark model and
  24 saved benchmark trials. The separate annual study also passed a saved-model
  audit covering 18,522 held-out predictions.
- AppTest and Playwright rendered all eight dashboard pages with fixture
  fallback disabled. The priority comparison showed four methods across two
  matched windows and three methods across twelve observed windows. Playwright
  also rendered Overview at a 390 px viewport.

Run evidence is under `artifacts/release/` in `audit-fresh-winter.log`,
`audit-output-parity.log`, `audit-member1-final.log`, `audit-saved-models.log`,
`audit-zero-smoothing.log`, `audit-dashboard-smoke.log`, `audit-acquisition/`,
and `audit-annual/member1-audit.log`.
