"""
Render configuration for controlling how dbt nodes become Airflow tasks.

Controls node selection/exclusion, test behavior, load method, and
source rendering behavior.
"""

import logging
from typing import Any, Callable

from cosmos.config import RenderConfig
from cosmos.constants import LoadMode, TestBehavior

logger = logging.getLogger(__name__)


def create_render_config(
    select: list[str] | None = None,
    exclude: list[str] | None = None,
    test_behavior: TestBehavior = TestBehavior.AFTER_EACH,
    load_method: LoadMode = LoadMode.AUTOMATIC,
    emit_datasets: bool = True,
    node_converters: dict[Any, Callable[..., Any]] | None = None,
) -> RenderConfig:
    """Create a RenderConfig that controls how dbt nodes are rendered as Airflow tasks.

    Args:
        select: List of dbt select expressions to include specific nodes.
            Uses dbt selector syntax (e.g., ``["path:models/staging"]``,
            ``["tag:daily"]``, ``["model_name+"]``).
        exclude: List of dbt exclude expressions to skip specific nodes.
        test_behavior: How tests are organized relative to models:
            - ``AFTER_EACH``: Tests run in a TaskGroup with their model (default).
            - ``AFTER_ALL``: All tests run after all models complete.
            - ``NONE``: Tests are not rendered as tasks.
            - ``BUILD``: Uses ``dbt build`` instead of separate run/test.
        load_method: How Cosmos discovers dbt nodes:
            - ``AUTOMATIC``: Tries dbt ls, then manifest, then custom parser.
            - ``DBT_LS``: Runs ``dbt ls`` to discover nodes.
            - ``DBT_MANIFEST``: Reads a pre-built manifest.json.
            - ``CUSTOM``: Uses Cosmos's built-in YAML parser.
        emit_datasets: Whether to emit Airflow Datasets for cross-DAG dependencies.
        node_converters: Optional mapping of dbt resource types to custom
            Airflow operator factories.

    Returns:
        A configured RenderConfig instance.

    Example:
        >>> config = create_render_config(
        ...     select=["path:models/staging"],
        ...     test_behavior=TestBehavior.AFTER_EACH,
        ... )
    """
    kwargs: dict[str, Any] = {
        "test_behavior": test_behavior,
        "load_method": load_method,
        "emit_datasets": emit_datasets,
    }

    if select:
        kwargs["select"] = select
        logger.info("Selecting dbt nodes: %s", select)

    if exclude:
        kwargs["exclude"] = exclude
        logger.info("Excluding dbt nodes: %s", exclude)

    if node_converters:
        kwargs["node_converters"] = node_converters

    logger.info(
        "Render config: test_behavior=%s, load_method=%s",
        test_behavior.value,
        load_method.value,
    )

    return RenderConfig(**kwargs)
