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
