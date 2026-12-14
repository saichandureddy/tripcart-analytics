"""Ingest: generate new TripCart activity, then load it into the warehouse."""

import pendulum
from airflow.sdk import Asset, dag, task

RAW_DATA = Asset("tripcart_raw")


@dag(
    schedule="@daily",
    start_date=pendulum.datetime(2026, 1, 1, tz="UTC"),
    catchup=False,
    tags=["tripcart", "ingest"],
)
def tripcart_ingest():

    @task.bash
    def simulate():
        return "cd /opt/tripcart && /opt/tripcart-venv/bin/python -m simulator"

    @task.bash(outlets=[RAW_DATA])
    def load():
        return "cd /opt/tripcart && /opt/tripcart-venv/bin/python -m ingestion all"

    simulate() >> load()
    
tripcart_ingest()