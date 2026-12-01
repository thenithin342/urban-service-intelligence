# Architecture

## Sample acquisition and ETL (Phases 0–2)

SODA API (erm2-nwe9)
  -> scripts/download_sample.py + src/ingestion/downloader.py
  -> data/raw/*.csv + data/manifests/manifest_*.json
  ->+- src/analytics/eda.py (pandas profiling + aggregates)
    |  -> artifacts/eda_sample/*.csv + profile.json
    |  -> dashboard/app.py (Streamlit, reads artifacts only)
    |  -> reports/data_quality.md (measured profile)
    |
    +-> scripts/run_etl.py + src/processing/clean.py (Spark, Phase 2)
       -> data/processed/nyc311_clean/ (Parquet, partitioned year/month)
       -> data/processed/etl_quality.json (machine-readable metrics)

## Historical pipeline and dashboard

Historical acquisition and ETL produce the winter cleaned Parquet. Member 1
builds aggregate analytics, clustering and demand forecasts. Member 2 mines
complaint baskets and estimates seven-day closure probabilities. Member 3
combines the demand and closure contracts with observed counts for priority
scoring and backtesting. The dashboard reads the ten shared tables, Member 1
aggregate analytics and their manifests. It does not read record-level data.

The [Windows runbook](runbook_windows.md) gives the execution order. The
[regression audit](../reports/release/phase6-end-to-end.md) records the
isolated winter reproduction.

Local Spark only (single-machine, local[2]). Not a multi-node cluster.
No Kafka/K8s/cloud in MVP.
