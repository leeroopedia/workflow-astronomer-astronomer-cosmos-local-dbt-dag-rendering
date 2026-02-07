#!/usr/bin/env python3
"""
Render a dbt project as an Airflow DAG using Cosmos local execution mode.

This script demonstrates the complete workflow for converting a dbt project
into a native Airflow DAG. It can be used standalone for validation or as
a reference for building your own DAG files.

Usage:
    python scripts/render_dag.py --project-path /path/to/dbt/project
    python scripts/render_dag.py --project-path ./dbt_project --profile-name default --target dev
    python scripts/render_dag.py --help
"""

import argparse
import logging
import sys
from pathlib import Path

# Add project root to path for imports
sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from src.config.project import create_project_config
from src.config.profile import create_profile_config
from src.config.operator_args import build_operator_args
from src.config.render import create_render_config
from src.config.execution import create_execution_config
from src.graph.dag_builder import build_dbt_dag

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(name)s | %(message)s",
)
logger = logging.getLogger(__name__)


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description=__doc__,
        formatter_class=argparse.RawDescriptionHelpFormatter,
    )
    parser.add_argument(
        "--project-path",
        type=str,
        required=True,
        help="Path to the dbt project directory (must contain dbt_project.yml).",
    )
    parser.add_argument(
        "--dag-id",
        type=str,
        default="cosmos_local_dag",
        help="Airflow DAG identifier (default: cosmos_local_dag).",
    )
    parser.add_argument(
        "--profile-name",
        type=str,
        default="default",
        help="dbt profile name (default: default).",
    )
    parser.add_argument(
        "--target",
        type=str,
        default="dev",
        help="dbt target name (default: dev).",
    )
    parser.add_argument(
        "--conn-id",
        type=str,
        default=None,
        help="Airflow connection ID for automatic profile mapping.",
    )
    parser.add_argument(
        "--profiles-yml",
        type=str,
        default=None,
        help="Path to an existing profiles.yml file.",
    )
    parser.add_argument(
        "--install-deps",
        action="store_true",
        default=True,
        help="Run dbt deps before each task (default: True).",
    )
    parser.add_argument(
        "--full-refresh",
        action="store_true",
        default=False,
        help="Force full refresh on incremental models.",
    )
    parser.add_argument(
        "--select",
        type=str,
        nargs="*",
        default=None,
        help="dbt select expressions (e.g., path:models/staging tag:daily).",
    )
    parser.add_argument(
        "--exclude",
        type=str,
        nargs="*",
        default=None,
        help="dbt exclude expressions.",
    )
    parser.add_argument(
        "--schedule",
        type=str,
        default="@daily",
        help="Airflow schedule expression (default: @daily).",
    )
    parser.add_argument(
        "--validate-only",
        action="store_true",
        default=False,
        help="Validate configuration without rendering the DAG.",
    )
    return parser.parse_args()


def main() -> None:
    args = parse_args()

    logger.info("Starting local dbt DAG rendering workflow")

    # Step 1: Configure project paths
    logger.info("Step 1: Configuring project paths...")
    project_config = create_project_config(
        dbt_project_path=args.project_path,
    )
    logger.info("  Project: %s", project_config.dbt_project_path)

    # Step 2: Set up profile configuration
    logger.info("Step 2: Setting up profile configuration...")
    if args.profiles_yml:
        profile_config = create_profile_config(
            profile_name=args.profile_name,
            target_name=args.target,
            profiles_yml_filepath=args.profiles_yml,
        )
    elif args.conn_id:
        profile_config = create_profile_config(
            profile_name=args.profile_name,
            target_name=args.target,
            conn_id=args.conn_id,
        )
    else:
        logger.info("  No connection specified; using default Postgres mapping.")
        logger.info("  Set --conn-id or --profiles-yml for production use.")
        from cosmos.profiles import PostgresUserPasswordProfileMapping
        profile_config = create_profile_config(
            profile_name=args.profile_name,
            target_name=args.target,
            profile_mapping=PostgresUserPasswordProfileMapping(
                conn_id="airflow_db",
                profile_args={"schema": "public"},
                disable_event_tracking=True,
            ),
        )
    logger.info("  Profile: %s/%s", args.profile_name, args.target)

    # Step 3: Configure operator arguments
    logger.info("Step 3: Configuring operator arguments...")
    operator_args = build_operator_args(
        install_deps=args.install_deps,
        full_refresh=args.full_refresh,
    )
    logger.info("  install_deps=%s, full_refresh=%s", args.install_deps, args.full_refresh)

    # Optional: Configure render and execution settings
    render_config = None
    if args.select or args.exclude:
        render_config = create_render_config(
            select=args.select,
            exclude=args.exclude,
        )

    execution_config = create_execution_config()

    if args.validate_only:
        logger.info("Validation complete. Configuration is valid.")
        logger.info("  Project path: %s", project_config.dbt_project_path)
        logger.info("  Profile: %s/%s", args.profile_name, args.target)
        logger.info("  DAG ID: %s", args.dag_id)
        return

    # Steps 4-5: Instantiate DbtDag (triggers graph parsing and task generation)
    logger.info("Steps 4-5: Building DbtDag (parsing graph and generating tasks)...")
    dag = build_dbt_dag(
        dag_id=args.dag_id,
        project_config=project_config,
        profile_config=profile_config,
        operator_args=operator_args,
        render_config=render_config,
        execution_config=execution_config,
        schedule=args.schedule,
        tags=["dbt", "cosmos", "local"],
    )

    # Report results
    logger.info("DAG rendered successfully!")
    logger.info("  DAG ID: %s", dag.dag_id)
    logger.info("  Tasks: %d", len(dag.tasks))
    logger.info("  Schedule: %s", args.schedule)
    logger.info("")
    logger.info("Task list:")
    for task in sorted(dag.tasks, key=lambda t: t.task_id):
        upstream = [t.task_id for t in task.upstream_list]
        logger.info("  - %s (upstream: %s)", task.task_id, upstream or "none")

    # Step 6: Runtime execution happens when Airflow triggers the DAG
    logger.info("")
    logger.info(
        "Step 6: Runtime execution will occur when Airflow triggers the DAG. "
        "Each task will execute its corresponding dbt command locally."
    )
    logger.info("Workflow complete.")


if __name__ == "__main__":
    main()
