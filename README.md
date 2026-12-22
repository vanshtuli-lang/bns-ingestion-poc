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

Each step uses the `blob_to_databricks` blueprint. It follows the same control-file flow as `blob_control_file_tour` and renders this task group:

1. `wait_for_control_file`: deferrable `WasbBlobSensor` waits for `<container>/<source_folder>/<control_file>`. The upstream system writes the control file **last**.
2. `list_files`: every file in the folder with the step's `file_format` extension (`.csv`, `.json` or `.parquet`).
3. `clear_staging`: empties the step's Databricks Volume folder (`<volume_path>/<target_table>/`).
4. `upload_to_volume` (one mapped task per file): copies each file into that Volume folder.
5. `load_table`: `DatabricksSqlOperator` runs `CREATE OR REPLACE TABLE <target_table>` from `read_files(...)` over all staged files, on the SQL warehouse set on the connection. Safe to re-run.
6. `consume_control_file`: deletes the control file so the next drop triggers a new load.

| YAML | Folder (`landing/...`) | Control file | Type | Table |
|---|---|---|---|---|
| `bns_transactions_ingest` | `transactions/` | `transactions.ctl` | CSV | `bns_poc.bronze.transactions_csv` |
| `bns_customers_ingest` | `customers/` | `customers.ctl` | JSON (JSON Lines) | `bns_poc.bronze.customers_json` |
| `bns_reference_data_ingest` | `reference/fx_rates/` | `fx_rates.ctl` | CSV | `bns_poc.bronze.fx_rates` |
| | `reference/branches/` | `branches.ctl` | PARQUET | `bns_poc.bronze.branches` |

**To add a new feed or DAG**, copy a `*.dag.yaml` and change the `dag_id`, `source_folder`, `control_file`, `file_format` and `target_table` fields. Use a `target_table` no other feed writes to. You don't need to change any Python. Every value a DAG uses is written directly in its YAML file.

## Connections (assumed)

| Conn ID | Type | Notes |
|---|---|---|
| `azure_blob_default` | Azure Blob Storage (`wasb`) | Service principal or account key for the storage account |
| `databricks_default` | Databricks | Workspace host + PAT/SP token + SQL warehouse **HTTP Path**. All DAGs read the warehouse path from this connection |

Databricks doesn't need access to the storage account: Airflow copies the files into a Databricks Volume (`bns_poc.landing.raw_files`, created by `include/databricks/setup.sql`).

## Validate

```bash
cd dags && blueprint lint
```

```bash
astro dev pytest
```

## Demo: blueprint DAGs (one file type per feed)

Sample files live in `include/sample_blueprint_feeds/`, laid out exactly as they go in the `landing` container. Each feed has its data files plus a `.ctl` control file.

1. One-time: run `include/databricks/setup.sql` and set **HTTP Path** on `databricks_default` (see the tour setup below).
2. In Airflow, unpause `bns_transactions_ingest`, `bns_customers_ingest` and `bns_reference_data_ingest`, then **Trigger** each one. Each step sits in `wait_for_control_file` (deferred, purple).
3. Upload the data files, then the control files **last**:

```bash
ACCT=<storage-account>
cd include/sample_blueprint_feeds
# data files first
az storage blob upload-batch -d landing -s . --pattern "*.csv"     --account-name $ACCT --overwrite
az storage blob upload-batch -d landing -s . --pattern "*.json"    --account-name $ACCT --overwrite
az storage blob upload-batch -d landing -s . --pattern "*.parquet" --account-name $ACCT --overwrite
# control files last: "go!"
az storage blob upload-batch -d landing -s . --pattern "*.ctl"     --account-name $ACCT --overwrite
```

4. Within about a minute each sensor fires. Show `upload_to_volume` expanding to one task per file (2 for transactions, 2 for customers, 1 each for fx_rates and branches), then `load_table`, then `consume_control_file`.
5. In Databricks SQL Editor:

```sql
SELECT * FROM bns_poc.bronze.transactions_csv;  -- 5 rows from 2 CSV files
SELECT * FROM bns_poc.bronze.customers_json;    -- 3 rows from 2 JSON files
SELECT * FROM bns_poc.bronze.fx_rates;          -- 3 rows (CSV)
SELECT * FROM bns_poc.bronze.branches;          -- 3 rows (Parquet)
```

To show one feed on its own, e.g. customers:

```bash
az storage blob upload-batch -d landing/customers -s customers --pattern "*.json" --account-name $ACCT --overwrite
az storage blob upload -c landing -n customers/customers.ctl -f customers/customers.ctl --account-name $ACCT --overwrite
```

**Talking point:** the four feeds are four YAML files and one Python template (`dags/blueprints.py`). A new feed is a new YAML file: copy one, change the folder, control file, type and table.

## Demo: blob control file ➜ Databricks

`blob_control_file_tour` waits for `landing/bns_feed/bns_feed.ctl`, loads every CSV in `landing/bns_feed/` into `bns_poc.bronze.<file name>`, then triggers `databricks_tour` (bronze ➜ silver ➜ gold notebooks on serverless Spark).

### One-time setup (Databricks Free Edition)

1. **SQL Editor**: run `include/databricks/setup.sql` (creates catalog `bns_poc`, schemas, and the Volume).
2. **SQL Warehouses > Serverless Starter Warehouse > Connection details**: copy the HTTP path (used in step 5).
3. **Workspace > your user folder**: create a folder `bns_poc`, then **Import** both files from `include/databricks/notebooks/`. Set `NOTEBOOK_DIR` in `databricks_tour.py`.
4. **Settings > Developer > Access tokens**: create a token.
5. **Airflow connection** `databricks_default`: type Databricks, host = your workspace URL, password = the token, HTTP Path = the path from step 2.

### Run it

```bash
astro dev restart        # picks up databricks-sdk
# unpause both DAGs, trigger blob_control_file_tour, then drop the files (control file LAST):
az storage blob upload-batch -d landing/bns_feed -s include/sample_feed --pattern "*.csv" --account-name <acct> --overwrite
az storage blob upload -c landing -n bns_feed/bns_feed.ctl -f include/sample_feed/bns_feed.ctl --account-name <acct> --overwrite
```

### Lineage in Astro Observe

**Observe > Assets > Open Lineage** shows one graph across both DAGs: Azure blob file ➜ `bronze.*` ➜ `silver.*` ➜ `gold.province_summary`.

### Failure + recovery demo

With the `demo_failures` param on (default), two `databricks_tour` tasks fail once and recover on retry:

- `silver_to_gold` (durable execution) crashes right after submitting. The retry reconnects to the same Databricks run (log: `Reconnecting to existing job`). **Job runs** in Databricks shows only one run.
- `refresh_table_stats` (task state store) crashes after 2 tables. The retry resumes at table 3.
