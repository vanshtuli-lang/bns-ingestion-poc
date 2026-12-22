"""Blueprint templates for the BNS ingestion POC.

One reusable step: wait for a control file in Azure Blob Storage / ADLS Gen2,
stage every file of one type (CSV / JSON / PARQUET) in a Databricks Volume, then
rebuild a Delta table from them on the SQL warehouse. Same flow as
blob_control_file_tour.

Every DAG is defined in a *.dag.yaml file under dags/ingestion/ -- add a YAML
file and you get a new DAG. No Python changes needed.
"""

from datetime import datetime
from typing import Any, Literal

from airflow.providers.databricks.operators.databricks_sql import DatabricksSqlOperator
from airflow.providers.microsoft.azure.hooks.wasb import WasbHook
from airflow.providers.microsoft.azure.operators.wasb_delete_blob import WasbDeleteBlobOperator
from airflow.providers.microsoft.azure.sensors.wasb import WasbBlobSensor
from airflow.sdk import TaskGroup, task
from blueprint import BaseModel, Blueprint, BlueprintDagArgs, ConfigDict, Field, TaskOrGroup


# --------------------------------------------------------------------------- #
# DAG-level arguments (top-level keys in every *.dag.yaml)
# --------------------------------------------------------------------------- #
class BnsDagArgsConfig(BaseModel):
    model_config = ConfigDict(extra="forbid")

    schedule: str | None = Field(default="@daily", description="Cron or preset")
    description: str | None = None
    owner: str = "bns-data-platform"
    retries: int = Field(default=1, ge=0)
    tags: list[str] = Field(default_factory=list)


class BnsDagArgs(BlueprintDagArgs[BnsDagArgsConfig], default=True):
    """Defaults shared by every ingestion DAG."""

    def render(self, config: BnsDagArgsConfig) -> dict[str, Any]:
        return {
            "schedule": config.schedule,
            "description": config.description,
            "start_date": datetime(2026, 1, 1),
            "catchup": False,
            "max_active_runs": 1,  # one load at a time: runs would race for the same control file
            "tags": ["bns-poc", "blueprint", *config.tags],
            "default_args": {"owner": config.owner, "retries": config.retries},
        }


# --------------------------------------------------------------------------- #
# Step template: Azure Blob (control file) -> Databricks Volume -> Delta table
# --------------------------------------------------------------------------- #
FILE_EXTENSIONS = {"CSV": ".csv", "JSON": ".json", "PARQUET": ".parquet"}

# Label each mapped upload task with its file name. Built from pieces on purpose:
# Blueprint renders this file's source through Jinja (the blueprint_step_code field),
# so a literal double-brace expression anywhere in this file fails every task.
MAP_INDEX_BY_FILE = "{" "{ blob_name }" "}"
READ_FILES_OPTIONS = {
    "CSV": "format => 'csv', header => true",
    "JSON": "format => 'json'",  # JSON Lines: one record per line
    "PARQUET": "format => 'parquet'",
}


class BlobToDatabricksConfig(BaseModel):
    model_config = ConfigDict(extra="forbid")

    # Source: Azure Blob Storage / ADLS Gen2
    container: str = Field(description="Blob container (ADLS filesystem)")
    source_folder: str = Field(description="Folder in the container the files land in, e.g. customers")
    control_file: str = Field(description="File written LAST to signal the drop is complete, e.g. customers.ctl")
    file_format: Literal["CSV", "JSON", "PARQUET"] = Field(
        default="CSV", description="Only files with this extension (.csv / .json / .parquet) are loaded"
    )
    wasb_conn_id: str = "azure_blob_default"

    # Destination: Databricks (Unity Catalog)
    target_table: str = Field(description="catalog.schema.table; rebuilt from all files in the drop")
    databricks_conn_id: str = "databricks_default"
    http_path: str | None = Field(
        default=None, description="SQL warehouse HTTP path. Leave unset to use the HTTP Path on the Databricks connection."
    )
    volume_path: str = Field(
        default="/Volumes/bns_poc/landing/raw_files",
        description="Databricks Volume files are staged in (created by include/databricks/setup.sql)",
    )

    # Behaviour
    poke_interval_seconds: int = Field(default=60, ge=10)
    timeout_minutes: int = Field(default=360, ge=1, description="Fail if no control file arrives within this time")


def _workspace_client(databricks_conn_id: str):
    """Databricks SDK client built from the Airflow connection (workspace URL + token)."""
    from airflow.sdk import Connection
    from databricks.sdk import WorkspaceClient

    conn = Connection.get(databricks_conn_id)
    host = conn.host if conn.host.startswith("http") else f"https://{conn.host}"
    return WorkspaceClient(host=host, token=conn.password)


class BlobToDatabricks(Blueprint[BlobToDatabricksConfig]):
    """Wait for a control file, stage every file of one type in a Databricks Volume,
    then rebuild one Delta table from them on the SQL warehouse.

    Same flow as blob_control_file_tour:
        wait_for_control_file   deferrable sensor on <source_folder>/<control_file>
        list_files              every .csv / .json / .parquet in the folder
        clear_staging           empty this step's Volume folder (drops files from older runs)
        upload_to_volume (xN)   one mapped task per file
        load_table              CREATE OR REPLACE <target_table> from all staged files
        consume_control_file    delete the control file so the next drop triggers a new load
    """

    def render(self, config: BlobToDatabricksConfig) -> TaskOrGroup:
        folder = config.source_folder.strip("/")
        extension = FILE_EXTENSIONS[config.file_format]
        staging = f"{config.volume_path.rstrip('/')}/{config.target_table}"  # one folder per target table

        with TaskGroup(group_id=self.step_id) as group:
            # Deferrable: frees the worker while waiting; the triggerer checks every poke_interval.
            wait_for_control_file = WasbBlobSensor(
                task_id="wait_for_control_file",
                wasb_conn_id=config.wasb_conn_id,
                container_name=config.container,
                blob_name=f"{folder}/{config.control_file}",
                deferrable=True,
                poke_interval=config.poke_interval_seconds,
                timeout=config.timeout_minutes * 60,
            )

            @task
            def list_files():
                files = WasbHook(wasb_conn_id=config.wasb_conn_id).get_blobs_list_recursive(
                    container_name=config.container, prefix=f"{folder}/", endswith=extension
                )
                print(f"Found {len(files)} {extension} files: {files}")
                if not files:
                    raise ValueError(f"Control file arrived but no {extension} files in {config.container}/{folder}/")
                return files

            @task
            def clear_staging():
                from databricks.sdk.errors import NotFound

                workspace = _workspace_client(config.databricks_conn_id)
                try:
                    entries = list(workspace.files.list_directory_contents(staging))
                except NotFound:
                    return  # first run: folder doesn't exist yet
                for entry in entries:
                    if not entry.is_directory:
                        workspace.files.delete(entry.path)
                print(f"Cleared {len(entries)} entries from {staging}")

            @task(map_index_template=MAP_INDEX_BY_FILE)
            def upload_to_volume(blob_name):
                import io

                data = WasbHook(wasb_conn_id=config.wasb_conn_id).download(config.container, blob_name).readall()
                file_name = blob_name.split("/")[-1]
                _workspace_client(config.databricks_conn_id).files.upload(
                    f"{staging}/{file_name}", io.BytesIO(data), overwrite=True
                )
                print(f"Uploaded {file_name} ({len(data)} bytes) to {staging}")

            # CREATE OR REPLACE: re-running never duplicates data.
            load_table = DatabricksSqlOperator(
                task_id="load_table",
                databricks_conn_id=config.databricks_conn_id,
                http_path=config.http_path,
                sql=f"""
                    CREATE OR REPLACE TABLE {config.target_table} AS
                    SELECT *, current_timestamp() AS _loaded_at
                    FROM read_files('{staging}/', {READ_FILES_OPTIONS[config.file_format]})
                """,
            )

            consume_control_file = WasbDeleteBlobOperator(
                task_id="consume_control_file",
                wasb_conn_id=config.wasb_conn_id,
                container_name=config.container,
                blob_name=f"{folder}/{config.control_file}",
            )

            files = list_files()
            staging_cleared = clear_staging()
            uploaded = upload_to_volume.expand(blob_name=files)

            wait_for_control_file >> [files, staging_cleared]
            staging_cleared >> uploaded >> load_table >> consume_control_file

        return group
