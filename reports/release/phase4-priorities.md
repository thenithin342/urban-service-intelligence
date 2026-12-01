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

The follow-up run added two matched historical cutoffs, February 15 and 22.
The target windows were February 16–22 and February 23–29. Both used a complete
held-out seven-day Member 1 demand horizon for 15 borough/category series.
Demand model selection and fitting used data through February 14. The Member 2
closure model was available February 1 and supplied exact age-seven cohorts.
The four methods shared the eligible units and next-window truth.

| Method | Mean precision@10 | Mean precision@25 | Mean precision@50 | Mean Spearman |
| --- | ---: | ---: | ---: | ---: |
| Model-assisted | 0.45 | 0.58 | 0.56 | 0.6671 |
| Observed priority | 0.50 | 0.58 | 0.60 | 0.6841 |
| Observed volume | 0.90 | 0.90 | 0.90 | 0.9221 |
| Random | 0.00 | 0.06 | 0.08 | 0.0078 |

On these two windows, the volume baseline aligned most closely with future
complaint volume. Two winter windows provide limited evidence about how the
rankings generalize or affect service outcomes. The full 12-window observed
comparison is preserved alongside the matched view.

## Verification

- Native priority run exited 0: 612 units, model sources present, 12 backtest
  windows, runtime 53.32 seconds.
- Member 1/Member 3 integration and Member 3 unit tests: 35 passed.
- New handoff tests prove incomplete demand horizons and non-exact closure
  windows fall back to observed inputs.
- Focused Ruff and `git diff --check` passed.

Evidence: `artifacts/release/phase4-priorities.log`,
`artifacts/release/model-assisted-priorities.log`,
`artifacts/member3/priorities/tables/priority_scores`,
`artifacts/member3/priorities/tables/priority_backtest`.
