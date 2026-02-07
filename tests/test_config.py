"""Tests for configuration module."""

import pytest
from pathlib import Path

from src.config.operator_args import build_operator_args


class TestBuildOperatorArgs:
    """Tests for build_operator_args function."""

    def test_defaults(self) -> None:
        args = build_operator_args()
        assert args["install_deps"] is True
        assert args["full_refresh"] is False

    def test_custom_values(self) -> None:
        args = build_operator_args(
            install_deps=False,
            full_refresh=True,
            vars={"schema": "analytics"},
        )
        assert args["install_deps"] is False
        assert args["full_refresh"] is True
        assert args["vars"] == {"schema": "analytics"}

    def test_extra_args_merged(self) -> None:
        args = build_operator_args(
            extra_args={"timeout": 300, "retries": 2},
        )
        assert args["timeout"] == 300
        assert args["retries"] == 2

    def test_env_vars(self) -> None:
        args = build_operator_args(
            env={"MY_VAR": "value"},
            append_env=True,
        )
        assert args["env"] == {"MY_VAR": "value"}
        assert args["append_env"] is True


class TestCreateProjectConfig:
    """Tests for project configuration validation."""

    def test_missing_project_path(self) -> None:
        from src.config.project import create_project_config
        with pytest.raises(ValueError, match="does not exist"):
            create_project_config("/nonexistent/path")

    def test_valid_project_path(self) -> None:
        from src.config.project import create_project_config
        project_path = Path(__file__).parent.parent / "dbt_project"
        config = create_project_config(dbt_project_path=project_path)
        assert config.dbt_project_path == project_path


class TestCreateProfileConfig:
    """Tests for profile configuration validation."""

    def test_no_source_raises(self) -> None:
        from src.config.profile import create_profile_config
        with pytest.raises(ValueError, match="Must provide one of"):
            create_profile_config(
                profile_name="default",
                target_name="dev",
            )

    def test_conflicting_options_raises(self) -> None:
        from src.config.profile import create_profile_config
        with pytest.raises(ValueError, match="Cannot specify both"):
            create_profile_config(
                profile_name="default",
                target_name="dev",
                conn_id="some_conn",
                profiles_yml_filepath="/some/path",
            )
