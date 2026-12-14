"""Transform: run the TripCart dbt project, one Airflow task per dbt model."""

import pendulum
from airflow.sdk import Asset
from cosmos import DbtDag, ExecutionConfig, ProfileConfig, ProjectConfig, RenderConfig
from cosmos.constants import TestIndirectSelection

DBT_PROJECT_DIR = "/opt/tripcart/dbt"

profile_config = ProfileConfig(
    profile_name="tripcart",
    target_name="dev",
    profiles_yml_filepath=f"{DBT_PROJECT_DIR}/profiles.yml",
)

tripcart_dbt = DbtDag(
    dag_id="tripcart_dbt",
    project_config=ProjectConfig(DBT_PROJECT_DIR),
    default_args={"retries": 2, "retry_delay": pendulum.duration(minutes=5)},
    profile_config=profile_config,
    render_config=RenderConfig(should_detach_multiple_parents_tests=True),
    execution_config=ExecutionConfig(
        dbt_executable_path="/opt/tripcart-venv/bin/dbt",
        test_indirect_selection=TestIndirectSelection.CAUTIOUS,
    ),
    schedule=[Asset("tripcart_raw")],
    start_date=pendulum.datetime(2026, 1, 1, tz="UTC"),
    catchup=False,
    max_active_runs=1,
    tags=["tripcart", "dbt"],
)