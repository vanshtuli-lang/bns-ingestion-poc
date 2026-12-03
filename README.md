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
