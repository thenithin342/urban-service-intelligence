---
title: End-to-End Project Completion - Plan
type: fix
date: 2026-11-30
execution: code
artifact_contract: ce-unified-plan/v1
product_contract_source: user-request-and-repository-audit
---

# End-to-End Project Completion - Plan

## Goal Capsule

Deliver all three workstreams as one reproducible, audited NYC 311 application.
Finish each phase, audit its outputs, and commit its owned files before proceeding.
Use the existing feature branch; do not merge main. Preserve the untracked supplied
PDF as an input document. Generated data, models, logs and figures remain ignored.
Execution is authorized by the user's request to finish all three members' work.

## Product Contract

### Problem Frame

The implementation has substantial verified components, but the local checkout lacks
Member 2 outputs, closure cohorts do not match the priority window, and reports disagree
with measured forecasting artifacts. Passing fixture CI does not establish a complete
real-data demonstration.

### Requirements

- R1. Preserve manifest-backed ingestion, ETL reconciliation and quality accounting.
- R2. Deliver temporal/spatial EDA, preprocessing and clustering comparisons with figures.
- R3. Deliver leakage-safe demand baselines and Spark regression comparisons, category
  forecasts, independent metrics and equivalent Pandas/Spark benchmarks.
- R4. Deliver real FP-Growth outputs, threshold sensitivity and a measured Apriori
  comparison on identical bounded transactions and thresholds.
- R5. Deliver closure baselines, learned-model comparisons, calibration, cohort error
  analysis and correctly timed closure cohorts without using outcome fields in scores.
- R6. Integrate demand and closure predictions into advisory priorities. Evaluate
  model-assisted rankings using predictions available at historical cutoffs.
- R7. Render all eight dashboard pages using real contract outputs, including filters,
  empty/error states, timestamps and source labels.
- R8. Demonstrate reproducible setup, strict output checks, regression tests, lint,
  accurate reports and a final execution receipt.
- R9. Audit and commit every phase separately; retain failures and their resolution.

### Scope Boundaries

All three members' existing modules are in scope. Annual demand experiments remain
separate from the coherent winter integration study. One annual cycle cannot support
repeat-year accuracy. No dispatch, staffing optimization, calibrated uncertainty,
multi-node deployment or fabricated performance/accuracy claim will be added.
The optional 2022-2025 archive is not necessary for the prototype's acceptance;
its absence must remain explicit. No extra algorithms solely to pad a report.

## Planning Contract

- KTD1. Use Dec 2023-Feb 2024 history for the joint integration run and keep the
  366-day demand study as a separate experiment. Model/date compatibility is explicit.
- KTD2. Reuse existing producers, contracts, adapters and installed dependencies.
  Resolve missing integration at its producer/consumer boundary, not by relabelling fixtures.
- KTD3. Distinguish cohort expected-open-at-age-seven from current unresolved backlog.
  Produce window-compatible cohorts and document that distinction in score metadata/UI.
- KTD4. Compare mining algorithms on the same bounded real baskets. Verify exact support
  parity; report sample limits and identical thresholds instead of scaling claims.
- KTD5. Audit and commit in dependency order (session-settled: user-directed — chosen
  over one final bulk commit so every phase has reviewable evidence).
- KTD6. Keep historical results immutable when rerunning into an isolated release root.
  Update consumer examples that hard-code old outputs when the verified contract changes.

## Implementation Units

### U1. Establish the release baseline and correct contradictory scope

Requirements: R1-R3, R8-R9. Dependencies: none.
Files: this plan, README.md, reports/member1/phases5_to_8_results.md,
docs/member1/demand_contract.md, reports/release/phase1-baseline.md.
Approach: reconcile source and producer hashes, saved audits, metric table values,
forecast/handoff counts and actual study grains. Document current versus historical
evidence and remaining gates. Preserve the supplied PDF; record corrections needed.
Test expectation: no behavior change; verify claims against local manifests and Parquet.
Verification: corrected documentation agrees with both study artifacts; whitespace clean.

### U2. Complete mining and publish real Member 2 mining contracts

Requirements: R4, R9. Dependencies: U1.
Files: configs/release.yaml, src/mining/, scripts/run_member2_mining.py,
tests/unit/test_member2_mining.py, reports/release/phase2-mining.md.
Approach: regenerate the real winter baskets, rules, itemsets and threshold experiments.
Add a bounded Apriori comparison using the same baskets/support as FP-Growth.
Patterns: existing fpgrowth and member2 evaluation helpers.
Tests: known basket support parity, repeated-item handling, empty frequent set,
real bounded-basket parity and published contract readback.
Verification: real contracts validate; independent rule arithmetic and algorithm
support parity pass; measured timing scope is documented.

### U3. Complete closure modeling and publish compatible cohorts

Requirements: R5, R9. Dependencies: U2.
Files: src/modeling/resolution.py, scripts/run_member2_resolution.py,
src/evaluation/member2_config.py, tests/unit/test_member2_resolution.py,
docs/member2/semantics.md, reports/release/phase3-closure.md.
Approach: run chronological winter models with label embargo, calibration and stability
tables. Publish seven-day cohorts usable by the final priority window while retaining
full-test evaluation separately. Record model cutoff and prediction population.
Tests: disjoint windows preserve population/sums; final partial window is explicit;
future-label perturbation, mature labels, unknown borough and zero counts.
Verification: all closure contracts validate and cohort sums reconcile to predictions;
saved models reload and independent metrics match.

### U4. Complete model-assisted priority integration and evaluation

Requirements: R6, R9. Dependencies: U3.
Files: scripts/run_member3_priorities.py, src/prioritization/backtest.py,
src/prioritization/scoring.py, tests/integration/test_member1_member3_handoff.py,
tests/unit/test_member3_priority.py, reports/release/phase4-priorities.md.
Approach: require complete matching demand horizons and correctly timed closure cohorts;
verify provenance/cutoffs and exclude ALL from category overrides. Preserve observed
fallback accounting. Evaluate available historical model predictions only after their
training cutoff, against observed-only, volume and random baselines on common windows.
Tests: incomplete/old horizons rejected, incompatible cohorts omitted, independent
overrides affect correct components, no ALL double counting, no future-trained inputs.
Verification: real demand and closure model units are nonzero; exact input parity and
rolling evaluation pass. Report proxy outcome limitations rather than allocation benefit.

### U5. Verify all dashboard views with real outputs

Requirements: R7, R9. Dependencies: U4.
Files: dashboard/, tests/app/, docs/member3/dashboard.md,
reports/release/phase5-dashboard.md.
Approach: verify all ten contracts and eight views, including filters, maps, forecast
dates, closure semantics, ranking components and source labels. Keep missing/fixture
states honest. Test desktop/mobile browser rendering where tooling permits.
Tests: all-real render, filtered/empty input, changed-output refresh, invalid contract,
no record-level dataset reads and no exceptions through navigation.
Verification: strict checks pass; every required panel REAL; launch and UI evidence saved.

### U6. Reproduce and audit the complete pipeline

Requirements: R1-R8, R9. Dependencies: U5.
Files: scripts/ (a small release runner only if existing commands need orchestration),
tests/integration/, .github/workflows/ci.yml, docs/runbook_windows.md,
reports/release/phase6-end-to-end.md.
Approach: execute the documented dependency sequence into isolated outputs, preserve
source hashes, record runtime versions, run real sample ETL and full regression/lint.
Rerun only experiments invalidated by changes. Keep timed benchmarks isolated from jobs.
Tests: existing unit/Spark/integration/app suites, strict contracts, saved model reload,
independent arithmetic, interrupted/missing-output behavior and documented clean setup.
Verification: real pipeline and required checks pass with explicit skip accounting;
no unreported fixture substitution or unchecked output is considered complete.

### U7. Reconcile documentation and deliver the final reviewable branch

Requirements: R8-R9. Dependencies: U6.
Files: README.md, docs/architecture.md, reports/member1/, reports/member2/,
reports/member3/, reports/release/final-delivery.md.
Approach: align every current claim with measured output, distinguish superseded dated
results, provide figure references and exact regeneration commands. Supply PDF correction
notes without overwriting the user's supplied PDF. Review final diff and commit history.
Test expectation: documentation/link/claim checks; rerun behavior checks only if code changes.
Verification: phase receipts identify actual checks, outputs and limitations; no large
data/secrets staged; existing branch pushed; main remains unmerged.

## Verification Contract

Each phase records changed behavior, focused tests, actual results, artifact lineage,
audit findings/fixes and limitations in its own reports/release receipt. A failing gate
is repaired before its phase is committed. Saved prior PASS files are historical evidence,
not proof of a fresh rerun. Heavy Spark work is sequential on this 16 GB Windows host.
Full regression includes the real-sample ETL case locally; clean CI skips must be named.
Strict shared output checks must finish without fixture allowances for the release run.

## Definition of Done

Every requirement has real execution or test evidence, all seven phases have an audited
commit, all ten shared contracts are real and valid, and the documented setup reaches
all eight dashboard pages. Reports agree with generated metrics and distinguish event,
prediction and acquisition dates. No merge into main or release approval is implied.

## Sources

Original team roadmap and Member 1 prompt in Git history before 8a7b96e; current
docs/data_contracts.md; reports/member1/task_a1_completion_report.md;
reports/member1/reproducibility_audit_report.md;
reports/member1/task_a3_verification_report.md; reports/member2/results.md;
reports/member3/integration_report.md; supplied Team 11 mid-report PDF.
