# ASBD experiment evidence and reproduction

**Experiment Results** in the dashboard reads the aggregate receipts in
this directory. It shows the report comparisons before the operational
dashboard tables have been generated. The evidence contains no request-level records.

Follow the [Windows runbook](../../docs/runbook_windows.md) to set up
Python 3.10, Java and Spark and generate the winter pipeline. Point the
report commands at an isolated artifact root with the verified winter
spatial outputs under its analytics directory. The closure comparison
also uses the saved test prediction table. For the annual study:

    python scripts/download_history.py --config configs/history_multiseason.yaml
    python scripts/run_history_etl.py --config configs/history_multiseason.yaml
    python scripts/build_features.py --config configs/demand_multiseason.yaml
    python scripts/train_models.py --config configs/demand_multiseason.yaml

Run the report checks from the checkout root, replacing the path arguments:

    python scripts/run_report_checks.py --root WINTER_ROOT --out REVIEW_OUTPUT --tasks forecasting closure clustering mining
    python scripts/run_genetic_ensemble.py --root WINTER_ROOT --output REVIEW_OUTPUT/genetic.json
    python scripts/run_extended_checks.py --winter WINTER_ROOT --annual artifacts/member1/demand_multiseason --output REVIEW_OUTPUT

These results use archived audited inputs. A fresh download can differ
because the city edits historical records. Compare coverage and generated
tables before treating a new snapshot as an exact replay. Local timing
also varies by host.

Run the comparison dashboard with:

    python -m streamlit run dashboard/app.py

Open **Experiment Results** under Models. The tabs cover forecasting,
closure calibration, frequent patterns and spatial assignment stability.
