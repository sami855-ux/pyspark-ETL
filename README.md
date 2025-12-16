# pyspark-ETL

Raw data (CSV/Parquet) → ETL pipeline (Spark + Prefect) → DuckDB → dbt models → BI tool dashboards

- Spark extracts and transforms raw data.
- DuckDB stores the transformed data.
- dbt creates additional analytics-ready models (e.g., aggregated tables, metrics, snapshots).
- BI tools connect to DuckDB and use dbt’s models to visualize insights.