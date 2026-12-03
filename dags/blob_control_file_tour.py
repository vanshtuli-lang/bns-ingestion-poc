"""
Blob Control File Tour: wait for files in Azure Blob Storage, the safe way.

The problem: an upstream system drops several CSV files into a folder, one at a
time. If we start processing as soon as the FIRST file appears, we might miss
files that haven't arrived yet, or read a file that is only half written.

The solution: the upstream system writes one extra, empty "control file"
(here: _READY) only AFTER all data files are complete. We wait for that
control file, and only then process the CSV files sitting next to it.

    landing/daily_feed/2026-12-03/accounts.csv
    landing/daily_feed/2026-12-03/transactions.csv
    landing/daily_feed/2026-12-03/_READY        <-- "all files are here, go!"

This file also contains a second, tiny DAG that shows off Assets: it runs
automatically whenever the first DAG finishes processing a batch.

Assumes an Airflow Connection called "azure_blob_default" to the storage account.
"""

from datetime import datetime

from airflow.providers.microsoft.azure.hooks.wasb import WasbHook
from airflow.providers.microsoft.azure.sensors.wasb import WasbBlobSensor
from airflow.sdk import Asset, dag, task

WASB_CONN_ID = "azure_blob_default"  # Credentials live in the Airflow Connection, not in code.
CONTAINER = "landing"

# FEATURE (Assets): an Asset is a named piece of data that Airflow keeps track of.
# Tasks can say "I update this Asset", and other DAGs can say "run me when it's updated".
# Every update shows up in the "Assets" page of the UI, with its history.
DAILY_FEED = Asset("bns_daily_feed")


@dag(
    schedule="@daily",
    start_date=datetime(2026, 12, 1),
    catchup=False,
    tags=["demo", "getting-started", "azure"],
)
def blob_control_file_tour():

    # FEATURE (Sensors): a sensor is a task that WAITS for something to be true,
    # here "this exact blob exists". {{ ds }} is filled in with the run's date
    # (e.g. 2026-12-03), so every day we look in that day's folder.
    wait_for_control_file = WasbBlobSensor(
        task_id="wait_for_control_file",
        wasb_conn_id=WASB_CONN_ID,
        container_name=CONTAINER,
        blob_name="daily_feed/{{ ds }}/_READY",
        poke_interval=300,  # Check every 5 minutes...
        timeout=60 * 60 * 6,  # ...give up after 6 hours (then the task fails).
        # FEATURE (Deferrable): while waiting, the task gives up its worker slot and
        # hands the waiting to Airflow's lightweight "triggerer". Hours of waiting
        # cost almost nothing. The task shows as "deferred" (purple) in the UI.
        deferrable=True,
        # Tip: to wait for ANY file in a folder instead of one exact file,
        # use WasbPrefixSensor(prefix="daily_feed/{{ ds }}/").
    )

    # The control file has arrived, so the batch is complete. Now find the
    # data files, keeping ONLY the type we care about (.csv). The control file
    # and anything else in the folder are ignored.
    @task
    def list_csv_files(ds):
        hook = WasbHook(wasb_conn_id=WASB_CONN_ID)  # Hooks: ready-made clients for external systems.
        files = hook.get_blobs_list_recursive(
            container_name=CONTAINER,
            prefix=f"daily_feed/{ds}/",
            endswith=".csv",
        )
        print(f"Found {len(files)} CSV files: {files}")
        return files

    # One task per file, all running in parallel (dynamic task mapping).
    @task
    def process_file(blob_name):
        print(f"Processing {blob_name} ...")
        # Real pipelines would load the file here, e.g. into Databricks.
        return blob_name

    # FEATURE (Assets): outlets=[DAILY_FEED] tells Airflow "when this task
    # succeeds, DAILY_FEED has been updated". That update is what triggers the
    # downstream DAG below. We can also attach a few details to the update.
    @task(outlets=[DAILY_FEED])
    def publish_daily_feed(processed_files, ds, outlet_events):
        processed_files = list(processed_files)
        outlet_events[DAILY_FEED].extra = {"date": ds, "file_count": len(processed_files)}
        print(f"Published {len(processed_files)} files for {ds}")

    files = list_csv_files()
    wait_for_control_file >> files
    publish_daily_feed(process_file.expand(blob_name=files))


blob_control_file_tour()


# --------------------------------------------------------------------------- #
# FEATURE (Asset scheduling): this DAG has no time schedule. It runs
# automatically every time blob_control_file_tour updates DAILY_FEED.
# Nobody has to guess "what time will the upstream data be ready?"
# --------------------------------------------------------------------------- #
@dag(
    schedule=[DAILY_FEED],
    start_date=datetime(2026, 12, 1),
    tags=["demo", "getting-started", "azure"],
)
def daily_feed_consumer():

    @task
    def build_report(triggering_asset_events):
        # Airflow passes in the Asset update(s) that triggered this run,
        # including the details the upstream task attached.
        for asset, events in triggering_asset_events.items():
            for event in events:
                print(f"{asset.name} was updated: {event.extra}")

    build_report()


daily_feed_consumer()
