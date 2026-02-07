"""
Advanced example: Local dbt DAG with node selection, custom test behavior,
and warning callbacks.

Demonstrates how to use RenderConfig for node filtering, ExecutionConfig for
invocation mode control, and on_warning_callback for test observability.
"""

import os
from datetime import datetime
from pathlib import Path

from cosmos import DbtDag, ProfileConfig, ProjectConfig
from cosmos.config import ExecutionConfig, RenderConfig
from cosmos.constants import ExecutionMode, InvocationMode, LoadMode, TestBehavior
from cosmos.profiles import PostgresUserPasswordProfileMapping

DEFAULT_DBT_ROOT_PATH = Path(__file__).parent.parent / "dbt_project"
DBT_PROJECT_PATH = Path(os.getenv("DBT_PROJECT_PATH", DEFAULT_DBT_ROOT_PATH))


def on_warning_callback(context: dict) -> None:
    """Log dbt test warnings for monitoring."""
    test_names = context.get("test_names", [])
    test_results = context.get("test_results", [])
    for name, result in zip(test_names, test_results):
        print(f"WARNING - Test '{name}': {result}")


profile_config = ProfileConfig(
    profile_name="default",
    target_name="dev",
    profile_mapping=PostgresUserPasswordProfileMapping(
        conn_id=os.getenv("DBT_CONN_ID", "example_conn"),
        profile_args={"schema": os.getenv("DBT_SCHEMA", "public")},
        disable_event_tracking=True,
    ),
)

# Render only staging models, run tests after each model
render_config = RenderConfig(
    select=["path:models/staging"],
    test_behavior=TestBehavior.AFTER_EACH,
    load_method=LoadMode.AUTOMATIC,
    emit_datasets=True,
)

# Use in-process dbtRunner for faster execution
execution_config = ExecutionConfig(
    execution_mode=ExecutionMode.LOCAL,
    invocation_mode=InvocationMode.DBT_RUNNER,
)

advanced_local_dag = DbtDag(
    project_config=ProjectConfig(
        DBT_PROJECT_PATH,
        env_vars={"DBT_TARGET_SCHEMA": os.getenv("DBT_SCHEMA", "analytics")},
        dbt_vars={"is_test_run": "false"},
        partial_parse=True,
    ),
    profile_config=profile_config,
    render_config=render_config,
    execution_config=execution_config,
    operator_args={
        "install_deps": True,
        "full_refresh": False,
    },
    on_warning_callback=on_warning_callback,
    schedule="0 6 * * *",  # Daily at 6 AM
    start_date=datetime(2024, 1, 1),
    catchup=False,
    dag_id="advanced_local_dbt_dag",
    default_args={"retries": 1, "retry_delay": 300},
    tags=["dbt", "cosmos", "local", "staging"],
    max_active_runs=1,
)
