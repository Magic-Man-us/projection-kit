"""Optional settings sources. Install projection-kit[settings] to use this module."""

from pathlib import Path

from ..contracts.errors import optional_dependency
from .plans import DatasetPlan, DatasetSettings
from .writer import Settings

with optional_dependency("settings", "pydantic_settings"):
    from pydantic_settings import (
        BaseSettings,
        PydanticBaseSettingsSource,
        SettingsConfigDict,
        YamlConfigSettingsSource,
    )

__all__ = ["DatasetSettings", "EnvironmentSettings", "ProjectionPlan"]


class EnvironmentSettings(BaseSettings, Settings):
    """Read writer settings on construction using Pydantic Settings precedence.

    Supply the same fields as Settings, or set PROJECTION_BACKEND__KIND and
    other PROJECTION_ variables. Use double underscores for nested fields.

    Args:
        backend: SQLite or server storage and partition settings.
        polling: Source pacing, overlap and checkpoint settings.
        capacity: Number of recent changes held in memory.
        retention: Number of durable changes retained for replay.
        chunk_size: Maximum rows per snapshot chunk.
        _env_prefix: Override the default PROJECTION_ namespace.
        _env_file: Optional path or paths to dotenv files. No file loads by default.
        _secrets_dir: Optional Pydantic secrets directory.

    Explicit values override the environment, then dotenv, secrets and defaults.
    Raises pydantic.ValidationError on missing or invalid writer settings.
    """

    model_config = SettingsConfigDict(
        env_prefix="PROJECTION_",
        env_nested_delimiter="__",
        dotenv_filtering="match_prefix",
        strict=True,
        frozen=True,
        extra="forbid",
        hide_input_in_errors=True,
    )


class ProjectionPlan(BaseSettings, DatasetPlan):
    """Load named dataset policies once at startup, without importing any providers.

    Args:
        projections: Dataset names mapped to their settings. Environment overrides
            use PROJECTIONS__NAME__FIELD. Use lowercase identifiers for names.
        _env_prefix: Optional deployment namespace such as TEST__.
        _env_file: Optional dotenv path. No files are read by default.
    """

    model_config = SettingsConfigDict(
        env_nested_delimiter="__",
        dotenv_filtering="only_existing",
        strict=True,
        frozen=True,
        extra="forbid",
        hide_input_in_errors=True,
    )

    @staticmethod
    def load(path: str | Path, *, prefix: str = "") -> "ProjectionPlan":
        """Read a required YAML file and apply environment overrides.

        Args:
            path: Trusted YAML file containing a projections mapping. Requires PyYAML.
            prefix: Optional namespace for process variables, for example TEST__.

        Returns:
            A validated plan with environment overrides applied to the file values.

        Raises:
            FileNotFoundError: The path does not point to a file.
            ValidationError: The merged dataset configuration is invalid.
        """
        file = Path(path)
        if not file.is_file():
            raise FileNotFoundError(file)

        class FilePlan(ProjectionPlan):
            @classmethod
            def settings_customise_sources(
                cls,
                settings_cls: type[BaseSettings],
                init_settings: PydanticBaseSettingsSource,
                env_settings: PydanticBaseSettingsSource,
                dotenv_settings: PydanticBaseSettingsSource,
                file_secret_settings: PydanticBaseSettingsSource,
            ) -> tuple[PydanticBaseSettingsSource, ...]:
                return env_settings, YamlConfigSettingsSource(settings_cls, yaml_file=file)

        return FilePlan(_env_prefix=prefix)
