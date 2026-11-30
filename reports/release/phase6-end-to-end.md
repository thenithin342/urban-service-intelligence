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

## Host limitation

The complete `pytest -q` run reached 22% and then stopped emitting output in the
Spark-heavy integration section. The three-module Spark batch showed the same
native Windows behavior and was interrupted after it stopped making progress;
there was no assertion failure or traceback. Individual Spark tests do pass, and
the real native Member 2 and Member 3 production runs completed successfully.
This is recorded as an environment/runtime limitation, not as a green full-suite
claim. A clean Linux/CI worker should rerun the complete suite before merge.

## Reproduction and safety

All release commands use the documented history input and existing contracts;
generated logs/models remain ignored. The supplied mid-report PDF remains
untracked and untouched. The branch has no merge into `main`.

Evidence: `artifacts/release/phase6-full-pytest.log`,
`artifacts/release/phase6-spark-pytest.log`,
`artifacts/release/phase6-unit-pytest.log`,
`artifacts/release/phase5-output-check.log`.
