"""
Example Airflow DAG: Render a dbt project using Cosmos local execution mode.

This DAG demonstrates the standard workflow for rendering a dbt project as a
native Airflow DAG. Place this file in your Airflow DAGs folder and update
the configuration variables to match your environment.

Steps:
    1. Configure project paths (DBT_PROJECT_PATH).
    2. Set up profile configuration (ProfileConfig with profile mapping).
    3. Configure operator arguments (install_deps, full_refresh).
    4. Instantiate DbtDag (triggers graph parsing and task generation).
    5-6. Graph parsing and runtime execution are handled automatically.
"""

import os
from datetime import datetime
from pathlib import Path

from cosmos import DbtDag, ProfileConfig, ProjectConfig
from cosmos.profiles import PostgresUserPasswordProfileMapping

# ---------------------------------------------------------------------------
# Step 1: Configure project paths
# ---------------------------------------------------------------------------
# Point to your dbt project. This path must be accessible on both the Airflow
# scheduler (for DAG parsing) and the worker (for task execution).
DEFAULT_DBT_ROOT_PATH = Path(__file__).parent.parent / "dbt_project"
DBT_PROJECT_PATH = Path(os.getenv("DBT_PROJECT_PATH", DEFAULT_DBT_ROOT_PATH))

# ---------------------------------------------------------------------------
# Step 2: Set up profile configuration
# ---------------------------------------------------------------------------
# Map an Airflow connection to a dbt profile. Replace 'example_conn' with
# your actual Airflow connection ID for the target database.
profile_config = ProfileConfig(
    profile_name="default",
    target_name="dev",
    profile_mapping=PostgresUserPasswordProfileMapping(
        conn_id=os.getenv("DBT_CONN_ID", "example_conn"),
        profile_args={"schema": os.getenv("DBT_SCHEMA", "public")},
        disable_event_tracking=True,
    ),
)

# ---------------------------------------------------------------------------
# Steps 3-4: Configure operator args and instantiate DbtDag
# ---------------------------------------------------------------------------
# DbtDag combines Airflow DAG parameters with Cosmos dbt configuration.
# On instantiation, it parses the dbt project graph (Step 5) and creates
# Airflow tasks that execute dbt commands locally at runtime (Step 6).
example_local_dag = DbtDag(
    # Cosmos / dbt configuration
    project_config=ProjectConfig(DBT_PROJECT_PATH),
    profile_config=profile_config,
    operator_args={
        "install_deps": True,   # Run dbt deps before each task
        "full_refresh": True,   # Force full refresh on incremental models
    },
    # Standard Airflow DAG parameters
    schedule="@daily",
    start_date=datetime(2024, 1, 1),
    catchup=False,
    dag_id="example_local_dbt_dag",
    default_args={"retries": 0},
    tags=["dbt", "cosmos", "local"],
)
