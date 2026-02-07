"""
Execution configuration for controlling how dbt commands are run.

Defines the execution mode (local, Kubernetes, Docker, etc.) and invocation
mode (subprocess vs. in-process dbtRunner).
"""

import logging
from pathlib import Path
from typing import Any

from cosmos.config import ExecutionConfig
from cosmos.constants import ExecutionMode, InvocationMode

logger = logging.getLogger(__name__)


def create_execution_config(
    execution_mode: ExecutionMode = ExecutionMode.LOCAL,
    invocation_mode: InvocationMode | None = None,
    dbt_executable_path: str | Path | None = None,
    dbt_project_path: str | Path | None = None,
) -> ExecutionConfig:
    """Create an ExecutionConfig for controlling dbt runtime behavior.

    In local execution mode, dbt commands run on the Airflow worker directly.
    The invocation mode controls whether dbt runs in-process (faster) or as
    a subprocess (more isolated).

    Args:
        execution_mode: Where dbt commands are executed. For this workflow,
            ``ExecutionMode.LOCAL`` is the standard choice.
        invocation_mode: How dbt is invoked:
            - ``None``: Let Cosmos auto-detect (prefers DBT_RUNNER if available).
            - ``InvocationMode.DBT_RUNNER``: Run dbt in-process via dbtRunner API.
            - ``InvocationMode.SUBPROCESS``: Spawn dbt as a subprocess.
        dbt_executable_path: Path to the dbt CLI executable. Only needed for
            subprocess invocation when dbt is not on the system PATH.
        dbt_project_path: Override project path for execution (useful when the
            execution environment differs from the parsing environment).

    Returns:
        A configured ExecutionConfig instance.

    Example:
        >>> config = create_execution_config(
        ...     execution_mode=ExecutionMode.LOCAL,
        ...     invocation_mode=InvocationMode.DBT_RUNNER,
        ... )
    """
    kwargs: dict[str, Any] = {
        "execution_mode": execution_mode,
    }

    if invocation_mode is not None:
        kwargs["invocation_mode"] = invocation_mode

    if dbt_executable_path is not None:
        kwargs["dbt_executable_path"] = str(dbt_executable_path)

    if dbt_project_path is not None:
        kwargs["dbt_project_path"] = str(dbt_project_path)

    logger.info(
        "Execution config: mode=%s, invocation=%s",
        execution_mode.value,
        invocation_mode.value if invocation_mode else "auto",
    )

    return ExecutionConfig(**kwargs)
