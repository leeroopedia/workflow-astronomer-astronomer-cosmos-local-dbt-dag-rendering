"""Tests for the project validation script."""

from pathlib import Path

import sys
sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from scripts.validate_project import validate_project


class TestValidateProject:
    """Tests for validate_project function."""

    def test_nonexistent_path(self) -> None:
        issues = validate_project(Path("/nonexistent/path"))
        assert len(issues) == 1
        assert "does not exist" in issues[0]

    def test_valid_project(self) -> None:
        project_path = Path(__file__).parent.parent / "dbt_project"
        issues = validate_project(project_path)
        assert len(issues) == 0

    def test_missing_dbt_project_yml(self, tmp_path: Path) -> None:
        # Create a directory without dbt_project.yml
        issues = validate_project(tmp_path)
        assert any("dbt_project.yml" in issue for issue in issues)
