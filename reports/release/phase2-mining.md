# Mining completion audit

Date: 2026-11-30. Input: verified winter history, 799,439 complaints.
Executed run_member2_mining.py with configs/history.yaml, then
compare_mining_algorithms.py sequentially on Python 3.10 / Spark 3.5.3.
The mining command's internal runtime was 191.9 seconds, including the grid.

| Output | Rows | Independent audit |
| --- | ---: | --- |
| Complete-week ZIP baskets | 2,460 | Spark equals pandas construction |
| Frequent itemsets | 1,339 | Shared contract valid |
| Primary rules | 4,768 | All support/confidence/lift/basket counts match exactly |
| Threshold experiments | 24 | Contract valid; no skipped settings |
| Secondary ZIP-day baskets | 16,855 | Independently rebuilt from source |
| Secondary rules | 853 | All rule metrics match exactly |

Three real shared mining outputs are published. Primary exclusions: 8,573 null-ZIP
records and 59,960 partial-week records, leaving 730,906 records in primary baskets.
Associations describe reporting co-occurrence, not causality.

## Apriori comparison

The comparator selects the first 256 chronological ZIP-week baskets, projected onto
their 12 most frequent items (count descending, name tie-break). Both algorithms
receive identical baskets and support 0.6. All 643 frequent itemsets have identical
integer frequencies. The search space is bounded to 4,095 nonempty itemsets.

One discarded warmup and three measured trials per implementation, alternating order:
Apriori Python median 0.0740 seconds; Spark FP-Growth median 0.7498 seconds.
Timing includes itemset materialization and excludes session startup, input preparation
and rules. This is a bounded implementation comparison, not a full-scale speed claim.
Raw times and input SHA256: artifacts/member2/mining/algorithm_comparison.json.

## Verification and review

The initial algorithm test failed before implementation. Independent review found a
stale PASS receipt could survive a failed rerun; a regression reproduced that failure,
then the comparator was fixed to clear previous success before reading inputs.
Review covered join/prune/support logic, bounds, duplicates, empty and long itemsets,
identical inputs, materialization timing and provenance.

Ten focused tests passed, including the real primary-rule regression (one upstream
PySpark deprecation warning). Focused Ruff and whitespace checks passed. All 853
secondary rules were checked in a separate independent source reconstruction.
Evidence: artifacts/release/phase2-mining.log, phase2-comparison.log, phase2-audit.json.
Generated data and models remain ignored. Closure, priority integration and all-real
dashboard verification remain later phases.
