# Release baseline audit

Inspection date: 2026-11-30. Baseline: feature/final-demand-export, 462b810.
Scope: all three workstreams. This receipt records inspection, not fresh model training.

## Findings and repairs

The winter category and annual model manifests both record producer SHA256
`0db7a61c4bf238827f522fdf43bbb39b46a53ac6455faf629f917018b9a5f92f`,
matching current src/modeling/demand.py. Their recorded raw manifest hashes also match.

| Study | Source rows | Days | Held-out predictions | Future rows | Handoff rows | Saved audit |
| --- | ---: | ---: | ---: | ---: | ---: | --- |
| Winter category | 799,439 | 91 | 14,994 | 147 | 21 | PASS |
| Annual category | 3,414,638 | 366 | 18,522 | 147 | 21 | PASS |

Both studies have 21 series and five metric tables. Winter selects seasonal_naive;
best validation MLlib is random_forest. Annual selects random_forest. The original
totals-only demand/ directory is an older study whose producer hash differs; it must
not be silently represented as current category evidence.

Corrected the continuation section in reports/member1/phases5_to_8_results.md:
its winter table, retained model, future/handoff counts, annual study grain and
artifact path disagreed with actual metric tables/manifests. Corrected feature and
prediction grain in the demand contract. Updated stale README forecast status.
The supplied PDF repeats the superseded winter metrics and annual grain description;
it remains untouched as the user's input and needs revised final submission material.

## Remaining acceptance gates

Member 2 code and reports exist, but artifacts/member2 is absent. Four real shared
tables are present: two demand and two priorities. Priority metadata reports 15
demand-model units and zero backlog-model units. Reported February closure cohorts
do not fit the final seven-day scoring window. The existing priority backtest uses
observed inputs and cannot establish model-assisted ranking benefit.

Historical logs: expansion regression 117 passed; later reports describe larger
repository suites. These counts are dated, overlapping evidence, not new verification.
The active Python 3.10 environment imports pandas 2.3.3, pyarrow 25.0.1 and Streamlit
1.65.0. Spark remains pinned to Python 3.10 / PySpark 3.5.3 / Java 17.

## Verification and scope

Documentation changes were checked against saved JSON manifests and small aggregate
Parquet metrics. No production behavior changed, so no new behavioral tests were
needed. Whitespace and source/producer hash checks are the phase gate. The seven-phase
plan defines subsequent real execution and full-suite requirements. Raw checkpoints,
datasets, models and the untracked PDF are excluded from this commit.
