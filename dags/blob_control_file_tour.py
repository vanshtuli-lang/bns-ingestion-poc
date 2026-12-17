"""
Blob Control File Tour: wait for a control file, then load every file into Databricks.

An upstream system drops CSV files into a blob folder, then writes a control
file LAST to say "all files are here". We wait for that control file, then load
every CSV in the folder into its own Databricks bronze table.

    landing/bns_feed/customers.csv
    landing/bns_feed/accounts.csv
    landing/bns_feed/transactions.csv
    landing/bns_feed/bns_feed.ctl      <-- control file: "go!"

Steps:
    wait_for_control_file   deferrable sensor, waits for bns_feed.ctl
    list_csv_files          find every CSV in the folder (we don't know how many)
    upload_to_volume  (xN)  copy each file into a Databricks Volume (one task per file)
    load_bronze_table (xN)  create/replace bronze.<file name> from that file
    consume_control_file    delete the control file, so the next drop triggers a new load,
                            and update the BNS_BRONZE Asset, which starts databricks_tour

Trigger this DAG manually (no schedule). It waits for the control file, then loads.

Why upload to a Volume? Databricks Free Edition can't read your Azure storage
directly, so Airflow copies the files into Databricks.

FEATURE (Lineage): Astro Observe shows blob file -> Volume file -> bronze table,
and databricks_tour continues it to silver and gold.
"""

import re
from datetime import datetime

from airflow.providers.databricks.operators.databricks_sql import DatabricksSqlOperator
from airflow.providers.microsoft.azure.hooks.wasb import WasbHook
from airflow.providers.microsoft.azure.operators.wasb_delete_blob import WasbDeleteBlobOperator
from airflow.providers.microsoft.azure.sensors.wasb import WasbBlobSensor
from airflow.sdk import Asset, Connection, dag, task
from openlineage.client.event_v2 import Dataset

WASB_CONN_ID = "azure_blob_default"  # Credentials live in Airflow Connections, not in code.
DATABRICKS_CONN_ID = "databricks_default"
SQL_WAREHOUSE_HTTP_PATH = "/sql/1.0/warehouses/13c248d9d4162df1"  # Databricks > SQL Warehouses > Connection details

CONTAINER = "landing"
FOLDER = "bns_feed"
CONTROL_FILE = f"{FOLDER}/bns_feed.ctl"
VOLUME_PATH = "/Volumes/bns_poc/landing/raw_files"  # created by include/databricks/setup.sql

# FEATURE (Assets): a named piece of data. When it's updated, any DAG scheduled
# on it (databricks_tour) starts automatically.
BNS_BRONZE = Asset("bns_bronze")


class BronzeLoadOperator(DatabricksSqlOperator):
    """FEATURE (Lineage): DatabricksSqlOperator reports the bronze table it writes
    on its own, but reads read_files('/Volumes/...') as a table named "read_files".
    We swap that for the Volume file, so each bronze table links to its source file.
    """

    def get_openlineage_facets_on_complete(self, task_instance):
        lineage = super().get_openlineage_facets_on_complete(task_instance)
        namespace = f"databricks://{self.get_db_hook().host}"
        files = re.findall(r"read_files\(\s*'([^']+)'", self.sql)
        lineage.inputs = [d for d in lineage.inputs if not d.name.endswith("read_files")]
        lineage.inputs += [Dataset(namespace=namespace, name=f) for f in files]
        return lineage


@dag(
    schedule=None,  # manual trigger only: click "Trigger" in the UI
    max_active_runs=1,  # one load at a time
    start_date=datetime(2026, 12, 1),
    catchup=False,
    default_args={"retries": 2},  # FEATURE (Retries): every task retries twice on failure
    tags=["demo", "azure", "databricks"],
)
def blob_control_file_tour():

    # FEATURE (Sensors + Deferrable): waits for the control file. While waiting,
    # the task frees its worker and the cheap "triggerer" checks every minute.
    # It shows as "deferred" (purple) in the UI.
    wait_for_control_file = WasbBlobSensor(
        task_id="wait_for_control_file",
        wasb_conn_id=WASB_CONN_ID,
        container_name=CONTAINER,
        blob_name=CONTROL_FILE,
        deferrable=True,
        poke_interval=60,
        timeout=60 * 60 * 6,  # give up (task fails) if no control file within 6 hours
    )

    @task
    def list_csv_files():
        hook = WasbHook(wasb_conn_id=WASB_CONN_ID)  # Hooks: ready-made clients for external systems
        files = hook.get_blobs_list_recursive(container_name=CONTAINER, prefix=f"{FOLDER}/", endswith=".csv")
        print(f"Found {len(files)} files: {files}")
        return files

    # FEATURE (Dynamic task mapping): .expand() below creates one copy of this
    # task per file, at run time. 3 files today, 30 tomorrow, same code.
    # (There's no ready-made "blob -> Databricks Volume" operator, so this is a
    # small Python task using the Azure hook + the Databricks SDK.)
    @task(map_index_template="{{ blob_name }}")
    def upload_to_volume(blob_name, ti):
        import io

        from databricks.sdk import WorkspaceClient

        wasb = WasbHook(wasb_conn_id=WASB_CONN_ID)
        data = wasb.download(CONTAINER, blob_name).readall()

        conn = Connection.get(DATABRICKS_CONN_ID)  # Databricks workspace URL + token
        host = conn.host if conn.host.startswith("http") else f"https://{conn.host}"
        workspace = WorkspaceClient(host=host, token=conn.password)

        file_name = blob_name.split("/")[-1]

        # FEATURE (Lineage): a Python task doesn't report what it read or wrote, so
        # we declare it. The file is only known at run time, so we set it here.
        account = wasb.get_conn().account_name
        ti.task.inlets = [Dataset(namespace=f"abfss://{CONTAINER}@{account}.dfs.core.windows.net", name=blob_name)]
        workspace_host = host.split("://")[1].rstrip("/")  # same format the Databricks operators use
        ti.task.outlets = [Dataset(namespace=f"databricks://{workspace_host}", name=f"{VOLUME_PATH}/{file_name}")]

        workspace.files.upload(f"{VOLUME_PATH}/{file_name}", io.BytesIO(data), overwrite=True)
        print(f"Uploaded {file_name} ({len(data)} bytes) to {VOLUME_PATH}")
        return file_name

    # One SQL statement per file: (re)build bronze.<name> from the uploaded CSV.
    # CREATE OR REPLACE means re-running never duplicates data.
    def bronze_sql(file_name):
        table = file_name.removesuffix(".csv")
        return f"""
            CREATE OR REPLACE TABLE bns_poc.bronze.{table} AS
            SELECT *, current_timestamp() AS _loaded_at
            FROM read_files('{VOLUME_PATH}/{file_name}', format => 'csv', header => true)
        """

    files = list_csv_files()
    uploaded = upload_to_volume.expand(blob_name=files)

    load_bronze_table = BronzeLoadOperator.partial(
        task_id="load_bronze_table",
        databricks_conn_id=DATABRICKS_CONN_ID,
        http_path=SQL_WAREHOUSE_HTTP_PATH,
    ).expand(sql=uploaded.map(bronze_sql))

    # Remove the control file so the next run waits for a NEW drop.
    # outlets=[BNS_BRONZE]: when this succeeds, Airflow marks bronze as updated,
    # which kicks off databricks_tour.
    consume_control_file = WasbDeleteBlobOperator(
        task_id="consume_control_file",
        wasb_conn_id=WASB_CONN_ID,
        container_name=CONTAINER,
        blob_name=CONTROL_FILE,
        outlets=[BNS_BRONZE],
    )

    wait_for_control_file >> files
    load_bronze_table >> consume_control_file


blob_control_file_tour()
