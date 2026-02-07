#!/usr/bin/env python3
"""
Validate a dbt project structure for Cosmos compatibility.

Checks that the dbt project directory contains the required files and structure
for rendering as an Airflow DAG via Cosmos.

Usage:
    python scripts/validate_project.py --project-path /path/to/dbt/project
    python scripts/validate_project.py --help
"""

import argparse
import logging
import sys
from pathlib import Path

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
        help="Path to the dbt project directory.",
    )
    return parser.parse_args()


def validate_project(project_path: Path) -> list[str]:
    """Validate dbt project structure and return a list of issues found.

    Args:
        project_path: Path to the dbt project root.

    Returns:
        List of validation issue descriptions. Empty if all checks pass.
    """
    issues: list[str] = []

    # Check project directory exists
    if not project_path.exists():
        issues.append(f"Project directory does not exist: {project_path}")
        return issues

    if not project_path.is_dir():
        issues.append(f"Project path is not a directory: {project_path}")
        return issues

    # Check dbt_project.yml
    dbt_project_yml = project_path / "dbt_project.yml"
    if not dbt_project_yml.exists():
        issues.append(f"Missing dbt_project.yml at {project_path}")
    else:
        logger.info("[OK] dbt_project.yml found")

    # Check models directory
    models_dir = project_path / "models"
    if not models_dir.exists():
        issues.append(f"Missing models/ directory at {project_path}")
    else:
        model_files = list(models_dir.rglob("*.sql"))
        yml_files = list(models_dir.rglob("*.yml"))
        logger.info("[OK] models/ directory found (%d SQL files, %d YAML files)", len(model_files), len(yml_files))

    # Check optional directories
    for dir_name in ("seeds", "snapshots", "macros", "tests"):
        dir_path = project_path / dir_name
        if dir_path.exists():
            file_count = len(list(dir_path.rglob("*")))
            logger.info("[OK] %s/ directory found (%d files)", dir_name, file_count)
        else:
            logger.info("[--] %s/ directory not present (optional)", dir_name)

    # Check packages.yml (affects install_deps setting)
    packages_yml = project_path / "packages.yml"
    if packages_yml.exists():
        logger.info("[OK] packages.yml found (set install_deps=True in operator_args)")
    else:
        logger.info("[--] No packages.yml (install_deps can be set to False)")

    # Check for profiles.yml (should NOT be committed usually)
    profiles_yml = project_path / "profiles.yml"
    if profiles_yml.exists():
        logger.info("[!!] profiles.yml found in project (consider using Cosmos profile mappings instead)")

    return issues


def main() -> None:
    args = parse_args()
    project_path = Path(args.project_path).resolve()

    logger.info("Validating dbt project at: %s", project_path)
    logger.info("=" * 60)

    issues = validate_project(project_path)

    logger.info("=" * 60)
    if issues:
        logger.error("Validation FAILED with %d issue(s):", len(issues))
        for issue in issues:
            logger.error("  - %s", issue)
        sys.exit(1)
    else:
        logger.info("Validation PASSED. Project is ready for Cosmos rendering.")
        sys.exit(0)


if __name__ == "__main__":
    main()
