# Azure Databricks PySpark & Delta Lake Medallion Pipeline

An end-to-end **Bronze → Silver → Gold** data engineering pipeline built in **Azure Databricks / Databricks Community Edition** using **PySpark**, **Spark SQL**, and **Delta Lake**. The pipeline ingests multi-hub hourly aviation weather forecasts (`DEL`, `BOM`, `BLR`, `MAA`), applies window deduplication and data quality quarantine rules, performs idempotent Delta `MERGE` upserts, and models a Gold Star Schema for operational risk analytics.

## Medallion Architecture

- **Bronze Layer (`01_bronze_ingestion.ipynb`):**
  - Fetches hourly weather metrics (`temperature_2m`, `precipitation`, `wind_speed_10m`) from the Open-Meteo REST API.
  - Enforces an explicit PySpark `StructType` schema and appends to a date-partitioned Delta table (`bronze_hub_weather`).
- **Silver Layer (`02_silver_cleaning_quarantine.ipynb`):**
  - Deduplicates records on `(airport_code, forecast_time_utc)` using PySpark Window `ROW_NUMBER()`.
  - Routes out-of-range or null records into `silver_quarantine_weather` with explicit `quarantine_reason` labels.
  - Executes idempotent **Delta Lake `MERGE INTO`** upserts into `silver_hub_weather` (partitioned by `airport_code`).
- **Gold Layer (`03_gold_star_schema_sql.ipynb`):**
  - Models `gold_dim_airport`, `gold_dim_time`, and `gold_fact_hub_weather` Delta tables with derived `weather_risk_flag` classifications (`Normal`, `Moderate Watch`, `High Operational Risk`).
  - Runs Spark SQL analytical joins quantifying watch/risk hours and risk exposure percentages across hubs.

## Repository Structure

```text
databricks-pyspark-medallion-pipeline/
├── 01_bronze_ingestion.ipynb            # Raw API ingestion & partitioned Bronze Delta table
├── 02_silver_cleaning_quarantine.ipynb  # Window deduplication, quarantine routing & Delta MERGE
├── 03_gold_star_schema_sql.ipynb        # Gold Star Schema Delta tables & Spark SQL analytics
└── README.md                            # Architecture & execution guide
