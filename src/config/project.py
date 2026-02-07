"""
Project configuration for dbt projects.

Wraps Cosmos ProjectConfig to define filesystem paths, environment variables,
and dbt variables for the dbt project that will be rendered as an Airflow DAG.
"""

import logging
from pathlib import Path
from typing import Any

from cosmos import ProjectConfig

logger = logging.getLogger(__name__)


def create_project_config(
    dbt_project_path: str | Path,
    models_relative_path: str | Path = "models",
    seeds_relative_path: str | Path = "seeds",
    snapshots_relative_path: str | Path = "snapshots",
    manifest_path: str | Path | None = None,
    project_name: str | None = None,
    env_vars: dict[str, str] | None = None,
    dbt_vars: dict[str, str] | None = None,
    partial_parse: bool = True,
) -> ProjectConfig:
    """Create a ProjectConfig for a dbt project.

    The project path must point to a directory containing a valid dbt_project.yml
    and the standard dbt directory structure (models/, seeds/, snapshots/).

    Args:
        dbt_project_path: Absolute or relative path to the dbt project root directory.
        models_relative_path: Relative path to models directory within the project.
        seeds_relative_path: Relative path to seeds directory within the project.
        snapshots_relative_path: Relative path to snapshots directory within the project.
        manifest_path: Optional path to a pre-built manifest.json. When provided,
            Cosmos can skip running ``dbt ls`` and load the graph from the manifest.
        project_name: Override the project name from dbt_project.yml.
        env_vars: Environment variables passed to dbt at runtime.
        dbt_vars: Variables passed to dbt via the ``--vars`` flag.
        partial_parse: Enable partial parsing for faster dbt invocations.

    Returns:
        A configured ProjectConfig instance.

    Raises:
        ValueError: If the project path does not exist or is missing dbt_project.yml.

    Example:
        >>> config = create_project_config(
        ...     dbt_project_path="/opt/airflow/dbt/jaffle_shop",
        ...     env_vars={"DBT_TARGET_SCHEMA": "analytics"},
        ... )
    """
    project_path = Path(dbt_project_path)

    if not project_path.exists():
        raise ValueError(
            f"dbt project path does not exist: {project_path}. "
            "Ensure the path is accessible on both the Airflow scheduler "
            "(for DAG parsing) and worker (for task execution)."
        )

    dbt_project_yml = project_path / "dbt_project.yml"
    if not dbt_project_yml.exists():
        raise ValueError(
            f"No dbt_project.yml found at {project_path}. "
            "The path must point to a valid dbt project root."
        )

    logger.info("Configuring dbt project at: %s", project_path)

    kwargs: dict[str, Any] = {
        "dbt_project_path": project_path,
        "models_relative_path": models_relative_path,
        "seeds_relative_path": seeds_relative_path,
        "snapshots_relative_path": snapshots_relative_path,
        "partial_parse": partial_parse,
    }

    if manifest_path is not None:
        kwargs["manifest_path"] = Path(manifest_path)
        logger.info("Using pre-built manifest: %s", manifest_path)

    if project_name is not None:
        kwargs["project_name"] = project_name

    if env_vars is not None:
        kwargs["env_vars"] = env_vars

    if dbt_vars is not None:
        kwargs["dbt_vars"] = dbt_vars

    return ProjectConfig(**kwargs)
