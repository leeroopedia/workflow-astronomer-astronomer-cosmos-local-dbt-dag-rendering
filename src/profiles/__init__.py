"""
Profile mapping reference for supported database adapters.

Cosmos provides profile mapping classes for 16+ database types. Each mapping
translates an Airflow connection into a dbt profiles.yml entry automatically.

Common profile mappings:
- PostgresUserPasswordProfileMapping: Postgres with user/password auth.
- SnowflakeUserPasswordProfileMapping: Snowflake with user/password auth.
- BigQueryServiceAccountProfileMapping: BigQuery with service account.
- RedshiftUserPasswordProfileMapping: Redshift with user/password auth.
- DatabricksTokenProfileMapping: Databricks with token auth.

Usage:
    Import the mapping class and pass it to ``create_profile_config``::

        from cosmos.profiles import PostgresUserPasswordProfileMapping
        from src.config import create_profile_config

        profile = create_profile_config(
            profile_name="default",
            target_name="dev",
            profile_mapping=PostgresUserPasswordProfileMapping(
                conn_id="postgres_conn",
                profile_args={"schema": "public"},
            ),
        )
"""
