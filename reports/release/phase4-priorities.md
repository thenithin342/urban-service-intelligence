# Priority integration completion audit

Date: 2026-11-30. Native run: `scripts/run_member3_priorities.py --input
data/processed/member1_history --root .`, Spark 3.5.3, 799,439 history rows.

## Real handoff

The current scoring window is 2024-02-23 through 2024-02-29. Aggregation retained
139,956 created rows, 151,740 delay histogram rows and five borough coordinates;
612 borough/category units were scored. The demand override consumed the complete
Member 1 seven-day horizon for 2024-03-01 through 2024-03-07
(`demand-v2-seasonal_naive-2024-02-29`). The backlog override consumed the exact
Member 2 seven-day cohort for 2024-02-23 through 2024-02-29
(`member2-closure-v2`). Both values are model-assisted, while unrepresented
units retain observed values and the metadata reports their counts.

The handoff now rejects incomplete or duplicate demand horizons, mixed model
versions/cutoffs, `complaint_type=ALL`, stale training cutoffs, incompatible
closure horizon/window metadata, non-exact cohort windows, duplicate cohort keys,
and model values from observed outcome columns. Rejected inputs leave a clear
observed-fallback reason in the contract metadata.

## Rolling evaluation

The native backtest evaluated 12 common historical windows against three methods.
At k=10, priority precision averaged 0.5250 (Spearman 0.7095), volume-only
0.8917 (0.9378), and random 0.0167 (-0.0060). At k=25 the corresponding
precisions were 0.5267, 0.8633 and 0.0500; at k=50 they were 0.5867, 0.8917
and 0.0767. Volume-only is the natural future-volume baseline and winning here
is expected; the advisory score intentionally adds backlog and delay rather than
optimizing only for volume.

The saved Member 1/Member 2 model artifacts provide one retrospective origin and
do not include a complete post-origin target window inside the Dec-Feb history.
Therefore the rolling evaluation is explicitly observed-only, not presented as
a fabricated model-assisted accuracy result. The current score is model-assisted
and its sources/cutoffs are recorded separately from the backtest.

## Verification

- Native priority run exited 0: 612 units, model sources present, 12 backtest
  windows, runtime 53.32 seconds.
- Member 1/Member 3 integration and Member 3 unit tests: 35 passed.
- New handoff tests prove incomplete demand horizons and non-exact closure
  windows fall back to observed inputs.
- Focused Ruff and `git diff --check` passed.

Evidence: `artifacts/release/phase4-priorities.log`,
`artifacts/member3/priorities/tables/priority_scores`,
`artifacts/member3/priorities/tables/priority_backtest`.
