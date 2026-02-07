"""Graph parsing and Airflow task generation from dbt project structures."""

from src.graph.dag_builder import build_dbt_dag

__all__ = ["build_dbt_dag"]
