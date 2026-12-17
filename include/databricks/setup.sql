-- One-time Databricks setup. Run in the SQL Editor on the "Serverless Starter Warehouse".
-- Safe to re-run.

CREATE CATALOG IF NOT EXISTS bns_poc;

CREATE SCHEMA IF NOT EXISTS bns_poc.landing;  -- holds the Volume Airflow uploads files to
CREATE SCHEMA IF NOT EXISTS bns_poc.bronze;   -- raw data (loaded by Airflow)
CREATE SCHEMA IF NOT EXISTS bns_poc.silver;   -- cleaned data (notebook 01)
CREATE SCHEMA IF NOT EXISTS bns_poc.gold;     -- aggregates (notebook 02)

CREATE VOLUME IF NOT EXISTS bns_poc.landing.raw_files;  -- /Volumes/bns_poc/landing/raw_files

-- After a run:
-- SELECT * FROM bns_poc.gold.province_summary;
