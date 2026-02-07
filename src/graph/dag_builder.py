"""
DAG builder that assembles a DbtDag from configuration components.

This module ties together the six workflow steps: project configuration,
profile setup, operator arguments, DbtDag instantiation, graph parsing,
and runtime execution setup.
"""

import logging
from datetime import datetime
from typing import Any, Callable

from cosmos import DbtDag, ProfileConfig, ProjectConfig
from cosmos.config import ExecutionConfig, RenderConfig

logger = logging.getLogger(__name__)


def build_dbt_dag(
    dag_id: str,
    project_config: ProjectConfig,
    profile_config: ProfileConfig,
    operator_args: dict[str, Any] | None = None,
    render_config: RenderConfig | None = None,
    execution_config: ExecutionConfig | None = None,
    schedule: str | None = "@daily",
    start_date: datetime | None = None,
    catchup: bool = False,
    default_args: dict[str, Any] | None = None,
    tags: list[str] | None = None,
    on_warning_callback: Callable[..., Any] | None = None,
    max_active_runs: int = 1,
) -> DbtDag:
    """Build a fully-rendered DbtDag from configuration components.

    This is the primary entry point for the workflow. It creates a ``DbtDag``
    that, upon instantiation:

    1. Parses the dbt project graph (models, seeds, tests, snapshots).
    2. Creates corresponding Airflow operators (DbtRunLocalOperator, etc.).
    3. Wires task dependencies to mirror the dbt dependency graph.

    The resulting DAG can be placed in the Airflow DAGs folder and will be
    automatically detected by the Airflow scheduler.

    Args:
        dag_id: Unique identifier for the Airflow DAG.
        project_config: dbt project configuration (paths, vars, env).
        profile_config: dbt profile configuration (database connection).
        operator_args: Arguments forwarded to every dbt operator
            (e.g., ``install_deps``, ``full_refresh``).
        render_config: Controls node selection, test behavior, and load method.
        execution_config: Controls execution mode and invocation mode.
        schedule: Airflow schedule expression (cron or preset like ``"@daily"``).
        start_date: DAG start date. Defaults to 2024-01-01.
        catchup: Whether Airflow should backfill missed DAG runs.
        default_args: Default arguments applied to all tasks in the DAG.
        tags: Airflow DAG tags for UI filtering.
        on_warning_callback: Callback invoked when dbt tests produce warnings.
        max_active_runs: Maximum concurrent DAG runs.

    Returns:
        A fully-rendered DbtDag with dbt tasks as Airflow operators.

    Example:
        >>> from src.config import (
        ...     create_project_config,
        ...     create_profile_config,
        ...     build_operator_args,
        ... )
        >>> project = create_project_config("/opt/airflow/dbt/jaffle_shop")
        >>> profile = create_profile_config(
        ...     profile_name="default",
        ...     target_name="dev",
        ...     conn_id="postgres_conn",
        ... )
        >>> dag = build_dbt_dag(
        ...     dag_id="jaffle_shop_dag",
        ...     project_config=project,
        ...     profile_config=profile,
        ...     operator_args=build_operator_args(install_deps=True),
        ... )
    """
    if start_date is None:
        start_date = datetime(2024, 1, 1)

    if default_args is None:
        default_args = {"retries": 0}

    dag_kwargs: dict[str, Any] = {
        "project_config": project_config,
        "profile_config": profile_config,
        "schedule": schedule,
        "start_date": start_date,
        "catchup": catchup,
        "dag_id": dag_id,
        "default_args": default_args,
        "max_active_runs": max_active_runs,
    }

    if operator_args is not None:
        dag_kwargs["operator_args"] = operator_args

    if render_config is not None:
        dag_kwargs["render_config"] = render_config

    if execution_config is not None:
        dag_kwargs["execution_config"] = execution_config

    if tags is not None:
        dag_kwargs["tags"] = tags

    if on_warning_callback is not None:
        dag_kwargs["on_warning_callback"] = on_warning_callback

    logger.info("Building DbtDag: dag_id=%s", dag_id)
    logger.info(
        "Project: %s | Profile: %s/%s",
        project_config.dbt_project_path,
        profile_config.profile_name,
        profile_config.target_name,
    )

    dag = DbtDag(**dag_kwargs)

    task_count = len(dag.tasks)
    logger.info(
        "DbtDag '%s' rendered with %d Airflow tasks",
        dag_id,
        task_count,
    )

    return dag
