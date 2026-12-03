"""Blueprint templates for the BNS ingestion POC.

One reusable step: wait for a file to land in Azure Blob Storage / ADLS Gen2,
then load it into a Databricks Delta table with COPY INTO.

Every DAG is defined in a *.dag.yaml file under dags/ingestion/ -- add a YAML
file and you get a new DAG. No Python changes needed.
"""

from datetime import datetime
from typing import Any, Literal

from airflow.providers.databricks.operators.databricks_sql import (
    DatabricksCopyIntoOperator,
    DatabricksSqlOperator,
)
from airflow.providers.microsoft.azure.operators.wasb_delete_blob import WasbDeleteBlobOperator
from airflow.providers.microsoft.azure.sensors.wasb import WasbPrefixSensor
from airflow.sdk import TaskGroup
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
            "tags": ["bns-poc", "blueprint", *config.tags],
            "default_args": {"owner": config.owner, "retries": config.retries},
        }


# --------------------------------------------------------------------------- #
# Step template: Azure Blob -> Databricks
# --------------------------------------------------------------------------- #
class BlobToDatabricksConfig(BaseModel):
    model_config = ConfigDict(extra="forbid")

    # Source: Azure Blob Storage / ADLS Gen2
    storage_account: str = Field(description="Azure storage account name")
    container: str = Field(description="Blob container (ADLS filesystem)")
    source_folder: str = Field(description="Folder in the container to watch, e.g. landing/transactions/{{ ds }}")
    file_pattern: str = Field(default="*", description="Glob for files to load, e.g. transactions_*.csv")
    file_format: Literal["CSV", "JSON", "PARQUET"] = "CSV"
    wasb_conn_id: str = "azure_blob_default"

    # Destination: Databricks (Unity Catalog)
    target_table: str = Field(description="catalog.schema.table")
    databricks_conn_id: str = "databricks_default"
    http_path: str | None = Field(default=None, description="SQL warehouse HTTP path")

    # Behaviour
    poke_interval_seconds: int = Field(default=60, ge=10)
    timeout_minutes: int = Field(default=60, ge=1)
    delete_source_after_load: bool = False


class BlobToDatabricks(Blueprint[BlobToDatabricksConfig]):
    """Wait for a file in Azure Blob Storage, then COPY INTO a Databricks table."""

    def render(self, config: BlobToDatabricksConfig) -> TaskOrGroup:
        folder = config.source_folder.strip("/")
        abfss_uri = f"abfss://{config.container}@{config.storage_account}.dfs.core.windows.net/{folder}/"
        format_options = {"header": "true", "inferSchema": "true"} if config.file_format == "CSV" else None

        with TaskGroup(group_id=self.step_id) as group:
            wait_for_file = WasbPrefixSensor(
                task_id="wait_for_file",
                container_name=config.container,
                prefix=f"{folder}/",
                wasb_conn_id=config.wasb_conn_id,
                poke_interval=config.poke_interval_seconds,
                timeout=config.timeout_minutes * 60,
                mode="reschedule",
            )

            # COPY INTO needs the table to exist; a column-less Delta table lets
            # COPY INTO infer the schema on first load (mergeSchema below).
            create_table = DatabricksSqlOperator(
                task_id="create_table_if_missing",
                databricks_conn_id=config.databricks_conn_id,
                http_path=config.http_path,
                sql=f"CREATE TABLE IF NOT EXISTS {config.target_table}",
            )

            # COPY INTO is idempotent: files already loaded are skipped on re-runs.
            copy_into = DatabricksCopyIntoOperator(
                task_id="copy_into_databricks",
                databricks_conn_id=config.databricks_conn_id,
                http_path=config.http_path,
                table_name=config.target_table,
                file_location=abfss_uri,
                pattern=config.file_pattern,
                file_format=config.file_format,
                format_options=format_options,
                copy_options={"mergeSchema": "true"},
            )

            wait_for_file >> create_table >> copy_into

            if config.delete_source_after_load:
                copy_into >> WasbDeleteBlobOperator(
                    task_id="delete_source_files",
                    container_name=config.container,
                    blob_name=f"{folder}/",
                    is_prefix=True,
                    wasb_conn_id=config.wasb_conn_id,
                )

        return group
