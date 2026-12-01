# Urban Service Intelligence

Scalable analytics prototype for NYC 311 service-request data:
demand prediction and transparent resource-allocation review.
Built on NYC Open Data (311 Service Requests from 2020 to Present,
dataset `erm2-nwe9`). A research and education decision-support
prototype. Advisory outputs only, NOT a municipal dispatch tool.

## Project status

- Phase 0 (repository, environment, Spark smoke test): done.
  See `docs/decisions.md`.
- Phase 1 (bounded acquisition, profiling, EDA): done.
  See `reports/data_quality.md` and `reports/methodology.md`.
- Phase 2 (PySpark ETL to partitioned Parquet plus a machine-readable
  quality report): done. See `reports/audit_phase2.md`.
- Member 1 Phase 3 (Spark EDA, spatial analysis, comparative clustering):
  implemented; see `reports/member1/phase3_findings.md` for saved evidence.
- Member 1 Phase 4 (bounded historical expansion and coverage audit):
  implemented; see `reports/member1/premerge_audit.md` for verification and coverage.
- Member 1 Phases 5-8 (demand regression/forecasting, forecast feature handoff,
  measured Pandas/Spark benchmarks, final artifact audit): implemented. See
  `reports/member1/phases5_to_8_results.md` for measured results and verification.
- Member 3 dashboard, output adapters/checks, advisory priorities, model handoff,
  CI and integration are implemented and verified against real Member 1/2/3
  contracts. The eight-page AppTest suite and the model-assisted current scoring
  window are recorded in `reports/release/phase4-priorities.md` and
  `reports/release/phase5-dashboard.md`.

The Member 1 winter category study (799,439 records) and annual demand study
(3,414,638 records, 366 days) have saved PASS audits. The annual study includes
21 borough/category series; pooled errors include overlapping ALL/category populations.
These are historical-origin experiments, not forecasts for today.

The all-member completion plan and phase acceptance gates are in
[the end-to-end plan](docs/plans/2026-11-30-end-to-end-completion.md).
The [final delivery review](reports/release/final-delivery.md) links the phase
receipts. The winter priority backtest includes
two matched model-assisted windows and the full 12-window observed comparison.
The regression audit records the Linux CI result, local real-data checks and
saved-model verification. The annual demand study is a separate experiment.

The latest Member 1 verification, fixes and known limits are recorded
in `reports/member1/phases5_to_8_results.md`, including the follow-up bug fixes.
The earlier pipeline audit remains
in `reports/member1/premerge_audit.md`.

## Technology stack

Python 3.10, PySpark 3.5.3 (local mode), Java 17, pandas, pyarrow,
scikit-learn, Streamlit, pytest, ruff. Exact pinned versions are in
`requirements.txt`. Parquet is the analytical storage format.

## Setup

Windows PowerShell (primary supported shell):

```powershell
py -V:3.10 -m venv .venv
.\.venv\Scripts\Activate.ps1
pip install -r requirements.txt
```

If the `py` launcher is unavailable, substitute the Python 3.10
interpreter path directly
(`C:\...\Python310\python.exe -m venv .venv`).
Python 3.13 is not supported: Spark Python workers crash on it
(see `docs/decisions.md`).

Linux/macOS:

```bash
python3.10 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
```

Prerequisites: Java 17 (`java -version`) and, on Windows only, a
one-time winutils install outside the repo
(`C:\hadoop\bin\winutils.exe` + `hadoop.dll` from a Hadoop 3.3.x
build, `HADOOP_HOME=C:\hadoop`, `C:\hadoop\bin` on PATH).
`src/utils/spark.py` pins the Spark driver and worker interpreters
to the running interpreter and auto-discovers `C:\hadoop`, so fresh
shells work without manual environment configuration.

## Usage

```powershell
.\.venv\Scripts\python.exe -m pytest -q
.\.venv\Scripts\python.exe scripts/download_sample.py --config configs/sample.yaml
.\.venv\Scripts\python.exe scripts/run_etl.py --config configs/sample.yaml
.\.venv\Scripts\python.exe scripts/run_member1_analytics.py --config configs/sample.yaml
.\.venv\Scripts\python.exe -m streamlit run dashboard/app.py
```

Member 3 priorities and output checks (full sequence from a fresh clone:
`docs/runbook_windows.md`):

```powershell
.\.venv\Scripts\python.exe scripts/run_member3_priorities.py --config configs/sample.yaml --input data/processed/member1_history
.\.venv\Scripts\python.exe scripts/check_outputs.py --allow-missing
```

The dashboard (`dashboard/app.py`, pages in `dashboard/views/`) reads only
small aggregate artifacts through `dashboard/adapters.py`, never the raw or
cleaned record-level data, and labels every panel REAL, FIXTURE or MISSING.

The original test, sample download, ETL and dashboard commands were verified
on the standard environment on 2026-10-14:
33 pytest tests passed; the dashboard additionally smoke-tested
headless (HTTP 200, no exceptions). `run_etl.py` also accepts
`--snapshot-date YYYY-MM-DD` and `--master`.

Member 1 historical expansion (separate from the 100k sample):

```powershell
.\.venv\Scripts\python.exe scripts/download_history.py --config configs/history.yaml
.\.venv\Scripts\python.exe scripts/run_history_etl.py --config configs/history.yaml
```

Downloads resume verified daily checkpoints. Row/storage limits fail explicitly
instead of truncating the time window. See `docs/member1/history_contract.md`.

Member 1 demand study and handoff (after historical ETL):

```powershell
.\.venv\Scripts\python.exe scripts/build_features.py --config configs/demand.yaml
.\.venv\Scripts\python.exe scripts/train_models.py --config configs/demand.yaml
.\.venv\Scripts\python.exe scripts/build_priority_features.py --config configs/demand.yaml
.\.venv\Scripts\python.exe scripts/benchmark.py --config configs/benchmark.yaml
.\.venv\Scripts\python.exe scripts/audit_member1.py --config configs/demand.yaml --benchmark-config configs/benchmark.yaml
```

Run benchmarks without competing Spark/model jobs. Forecasts are based on the
historical origin 2024-02-29, not today's date; three winter months do not establish
annual accuracy. Model selection uses validation data only. The demand scripts
do not train closure models or generate priority scores. Contracts and consumer
examples are in `docs/member1/demand_contract.md`.

## Repository layout

```text
configs/      Fixed acquisition/ETL windows (sample + full-scale)
data/         raw/ + processed/ (gitignored); manifests/ (small provenance JSON)
src/          ingestion, processing, analytics, mining, modeling,
              prioritization, evaluation, utils
scripts/      Sample/history downloads, ETL, analytics, demand feature/model
              study, handoff, benchmark and final audit commands
tests/        unit/, integration/, fixtures/
dashboard/    Streamlit app (reads computed artifacts only)
notebooks/    EDA notebooks (render src/ logic, hold no pipeline code)
artifacts/    Generated outputs (gitignored)
reports/      Data-quality, methodology, audit reports
docs/         Architecture, data dictionary, decisions log
```

## Data provenance and reproducibility

- Source: https://data.cityofnewyork.us/d/erm2-nwe9
- Every download writes `data/raw/*.csv` plus
  `data/manifests/manifest_*.json` (request URLs, filters,
  acquisition time, row counts, SHA256, failures, source metadata).
- Raw data, processed data, and artifacts are gitignored. Only code,
  configs, documentation, small manifests, and test fixtures are
  committed.
- Fixed historical `where` windows, stable `$order`, recorded seed
  (42), deterministic pandas and Spark transformations. Re-running the
  pipeline over the same inputs reproduces identical outputs
  (row-hash verified in `reports/audit_phase2.md`).

## Testing

`python -m pytest -q` runs unit tests (ingestion helpers, EDA logic,
ETL contract, CLI validation), Spark integration tests (real
Python-worker transformations, ETL edge cases, idempotent reruns),
and an end-to-end ETL test over the real 100,000-record sample.
`tests/app/` holds the dashboard adapter, check and Streamlit AppTest smoke
tests. `ruff check src scripts tests dashboard` must be clean. CI
(`.github/workflows/ci.yml`) runs lint and pytest on Python 3.10 / Java 17.

## Limitations

Single-machine local Spark (not a cluster); current sample covers
2024-01-01 to 2024-01-12; complaint volume measures reporting
frequency, not infrastructure quality; rankings, when added, will be
advisory absent real capacity and cost data. See `docs/decisions.md`
and phase progress reports for the full list.
