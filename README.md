# bns-ingestion-poc

Demo Astro project: config-driven ingestion from **Azure Blob Storage / ADLS Gen2** into **Databricks**, built with [Blueprint](https://github.com/astronomer/blueprint).

## How it works

```
dags/
  blueprints.py              # the reusable template (Python, written once)
  loader.py                  # builds one DAG per *.dag.yaml
  ingestion/
    bns_transactions_ingest.dag.yaml
    bns_customers_ingest.dag.yaml
    bns_reference_data_ingest.dag.yaml   # two feeds in one DAG, run in parallel
```

Each step uses the `blob_to_databricks` blueprint, which renders this task group:

1. `wait_for_file`: `WasbPrefixSensor` waits for files in `<container>/<source_folder>/`.
2. `create_table_if_missing`: `DatabricksSqlOperator` runs `CREATE TABLE IF NOT EXISTS`.
3. `copy_into_databricks`: `DatabricksCopyIntoOperator` runs `COPY INTO` from `abfss://...` for files matching `file_pattern`. `COPY INTO` is idempotent.
4. *(optional)* `delete_source_files`: `WasbDeleteBlobOperator` runs when `delete_source_after_load: true`.

**To add a new feed or DAG**, copy a `*.dag.yaml` and change the `dag_id`, `source_folder`, `file_pattern`, `file_format` and `target_table` fields. You don't need to change any Python. Every value a DAG uses is written directly in its YAML file.

## Connections (assumed)

| Conn ID | Type | Notes |
|---|---|---|
| `azure_blob_default` | Azure Blob Storage (`wasb`) | Service principal or account key for the storage account |
| `databricks_default` | Databricks | Workspace host + PAT/SP token. The SQL warehouse `http_path` is set in each DAG YAML |

Databricks must be able to read the `abfss://` location, either through a Unity Catalog external location or a storage credential.

## Validate

```bash
cd dags && blueprint lint
```

```bash
astro dev pytest
```

## Demo: blob control file ➜ Databricks

`blob_control_file_tour` waits for `landing/bns_feed/bns_feed.ctl`, loads every CSV in `landing/bns_feed/` into `bns_poc.bronze.<file name>`, then triggers `databricks_tour` (bronze ➜ silver ➜ gold notebooks on serverless Spark).

### One-time setup (Databricks Free Edition)

1. **SQL Editor**: run `include/databricks/setup.sql` (creates catalog `bns_poc`, schemas, and the Volume).
2. **SQL Warehouses > Serverless Starter Warehouse > Connection details**: copy the HTTP path into `SQL_WAREHOUSE_HTTP_PATH` in both DAGs.
3. **Workspace > your user folder**: create a folder `bns_poc`, then **Import** both files from `include/databricks/notebooks/`. Set `NOTEBOOK_DIR` in `databricks_tour.py`.
4. **Settings > Developer > Access tokens**: create a token.
5. **Airflow connection** `databricks_default`: type Databricks, host = your workspace URL, password = the token.

### Run it

```bash
astro dev restart        # picks up databricks-sdk
# unpause both DAGs, trigger blob_control_file_tour, then drop the files (control file LAST):
az storage blob upload-batch -d landing/bns_feed -s include/sample_feed --pattern "*.csv" --account-name <acct> --overwrite
az storage blob upload -c landing -n bns_feed/bns_feed.ctl -f include/sample_feed/bns_feed.ctl --account-name <acct> --overwrite
```

### Lineage in Astro Observe

**Observe > Assets > Open Lineage** shows one graph across both DAGs: Azure blob file ➜ Volume file ➜ `bronze.*` ➜ `silver.*` ➜ `gold.province_summary`.

### Failure + recovery demo

With the `demo_failures` param on (default), two `databricks_tour` tasks fail once and recover on retry:

- `silver_to_gold` (durable execution) crashes right after submitting. The retry reconnects to the same Databricks run (log: `Reconnecting to existing job`). **Job runs** in Databricks shows only one run.
- `refresh_table_stats` (task state store) crashes after 2 tables. The retry resumes at table 3.
