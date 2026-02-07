"""
Profile configuration for dbt database connections.

Maps Airflow connections to dbt profiles using Cosmos profile mapping classes.
Supports both automatic profile mapping and user-supplied profiles.yml files.
"""

import logging
from pathlib import Path
from typing import Any

from cosmos import ProfileConfig
from cosmos.profiles import get_automatic_profile_mapping
from cosmos.profiles.base import BaseProfileMapping

logger = logging.getLogger(__name__)


def create_profile_config(
    profile_name: str,
    target_name: str,
    conn_id: str | None = None,
    profile_mapping: BaseProfileMapping | None = None,
    profiles_yml_filepath: str | Path | None = None,
    profile_args: dict[str, Any] | None = None,
    disable_event_tracking: bool = True,
) -> ProfileConfig:
    """Create a ProfileConfig that maps an Airflow connection to a dbt profile.

    There are three ways to configure profiles (choose one):

    1. **Explicit profile mapping**: Pass a ``profile_mapping`` instance
       (e.g., ``PostgresUserPasswordProfileMapping``).
    2. **Automatic mapping**: Pass only ``conn_id`` and let Cosmos auto-detect
       the appropriate mapping class from the Airflow connection type.
    3. **User-supplied file**: Pass ``profiles_yml_filepath`` to use an existing
       profiles.yml file directly.

    Args:
        profile_name: The dbt profile name (must match the dbt project's profile setting).
        target_name: The dbt target name (e.g., ``"dev"``, ``"prod"``).
        conn_id: Airflow connection ID to auto-detect the profile mapping.
            Ignored if ``profile_mapping`` or ``profiles_yml_filepath`` is provided.
        profile_mapping: A Cosmos profile mapping instance that translates
            Airflow connection details into dbt profile fields.
        profiles_yml_filepath: Path to an existing profiles.yml file.
            Mutually exclusive with ``profile_mapping`` and ``conn_id``.
        profile_args: Additional arguments passed to the profile mapping
            (e.g., ``{"schema": "analytics"}``).
        disable_event_tracking: Disable dbt event tracking in the generated profile.

    Returns:
        A configured ProfileConfig instance.

    Raises:
        ValueError: If neither conn_id, profile_mapping, nor profiles_yml_filepath
            is provided, or if conflicting options are specified.

    Example:
        >>> from cosmos.profiles import PostgresUserPasswordProfileMapping
        >>> config = create_profile_config(
        ...     profile_name="default",
        ...     target_name="dev",
        ...     profile_mapping=PostgresUserPasswordProfileMapping(
        ...         conn_id="postgres_conn",
        ...         profile_args={"schema": "public"},
        ...     ),
        ... )
    """
    if profiles_yml_filepath and (conn_id or profile_mapping):
        raise ValueError(
            "Cannot specify both profiles_yml_filepath and "
            "conn_id/profile_mapping. Choose one approach."
        )

    if not profiles_yml_filepath and not profile_mapping and not conn_id:
        raise ValueError(
            "Must provide one of: conn_id (for auto-detection), "
            "profile_mapping (explicit mapping), or "
            "profiles_yml_filepath (existing file)."
        )

    if profiles_yml_filepath:
        filepath = Path(profiles_yml_filepath)
        logger.info("Using existing profiles.yml: %s", filepath)
        return ProfileConfig(
            profile_name=profile_name,
            target_name=target_name,
            profiles_yml_filepath=filepath,
        )

    if profile_mapping is None and conn_id is not None:
        logger.info("Auto-detecting profile mapping for connection: %s", conn_id)
        profile_mapping = get_automatic_profile_mapping(
            conn_id=conn_id,
            profile_args=profile_args or {},
        )

    if profile_mapping is not None:
        logger.info(
            "Using profile mapping: %s (type=%s)",
            type(profile_mapping).__name__,
            profile_mapping.dbt_profile_type,
        )

    return ProfileConfig(
        profile_name=profile_name,
        target_name=target_name,
        profile_mapping=profile_mapping,
    )
