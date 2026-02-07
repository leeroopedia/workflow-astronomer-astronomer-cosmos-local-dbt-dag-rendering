"""
Callback functions for dbt operator events.

Provides reusable callbacks for handling test warnings and other operator
events during DAG execution.
"""

import logging
from typing import Any

logger = logging.getLogger(__name__)


def log_test_warnings(context: dict[str, Any]) -> None:
    """Log dbt test warnings to Airflow task logs.

    This callback is triggered when a dbt test produces warnings (as opposed
    to failures). It extracts the test names and results from the context
    and logs them for observability.

    Args:
        context: Airflow context dictionary, extended by Cosmos with
            ``test_names`` and ``test_results`` keys.

    Example:
        Pass this as ``on_warning_callback`` when building the DAG::

            dag = build_dbt_dag(
                ...,
                on_warning_callback=log_test_warnings,
            )
    """
    test_names: list[str] = context.get("test_names", [])
    test_results: list[str] = context.get("test_results", [])

    logger.warning("dbt test warnings detected:")
    for name, result in zip(test_names, test_results):
        logger.warning("  Test '%s': %s", name, result)


def fail_on_test_warnings(context: dict[str, Any]) -> None:
    """Raise an exception when dbt tests produce warnings.

    Use this callback to enforce strict test behavior where warnings
    are treated as failures.

    Args:
        context: Airflow context dictionary with Cosmos test extensions.

    Raises:
        RuntimeError: Always raised when warnings are present.
    """
    test_names: list[str] = context.get("test_names", [])
    test_results: list[str] = context.get("test_results", [])

    details = [f"  {name}: {result}" for name, result in zip(test_names, test_results)]
    raise RuntimeError(
        f"dbt tests produced warnings (strict mode):\n" + "\n".join(details)
    )
