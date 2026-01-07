from __future__ import annotations
from abc import ABC, abstractmethod
from enum import Enum
import json
from typing import Any, Dict, Self
from pydantic import BaseModel, computed_field
from typing import Callable


class SchemaVersion(str, Enum):
    """Track schema versions for your models"""
    NO_VERSION = "no_version"
    V1_0_0 = "1.0.0"
    V1_1_0 = "1.1.0"
    V1_2_0 = "1.2.0"
    V1_3_0 = "1.3.0"
    V1_4_0 = "1.4.0"
    V1_5_0 = "1.5.0"
    V1_6_0 = "1.6.0"
    V2_0_0 = "2.0.0"
    V2_1_0 = "2.1.0"
    V2_2_0 = "2.2.0"
    V2_3_0 = "2.3.0"
    V2_4_0 = "2.4.0"
    # Add new versions as needed


class VersionedModel(BaseModel, ABC):
    @classmethod
    @abstractmethod
    def get_current_version(cls) -> SchemaVersion:
        """Get the current version for this model class"""
        pass

    @classmethod
    @abstractmethod
    def get_migration_registry(cls) -> MigrationRegistry:
        """Get the migration registry for this model class"""
        pass

    @classmethod
    def create_from_text(cls: Self,
                         text: str) -> Self:
        """Create an instance of the model from a JSON string, applying migrations as needed"""
        data: dict[str, Any] = json.loads(text)
        target_version = cls.get_current_version()
        cls.get_migration_registry().migrate(data, target_version)
        data.pop('schema_version', None)  # Remove version field before validation
        return cls.model_validate(data)

    @computed_field
    @property
    def schema_version(self) -> SchemaVersion:
        """Schema version field - consistent across all instances of this class"""
        return self.__class__.get_current_version()

    @classmethod
    def migration_method(
        cls: type[VersionedModel],
        from_version: SchemaVersion,
        to_version: SchemaVersion
    ) -> Callable[[Migration], Migration]:
        """Decorator to register a migration method"""
        def decorator(migration: Migration) -> None:
            cls.get_migration_registry().register(from_version, to_version, migration)

        return decorator


Migration = Callable[[dict[str, Any]], None]


class MigrationRegistry:
    """Registry for all migrations"""

    def __init__(self):
        self._migrations: dict[tuple[SchemaVersion, SchemaVersion], Migration] = {}

    def register(
        self,
        from_version: SchemaVersion,
        to_version: SchemaVersion,
        migration: Migration
    ) -> None:
        self._migrations[(from_version, to_version)] = migration

    def migrate(self, data: Dict[str, Any], target_version: SchemaVersion) -> None:
        """Migrate data to target version"""
        current_version = data.get('schema_version', SchemaVersion.NO_VERSION)

        while current_version != target_version:
            for (f, t), migration in self._migrations.items():
                if f != current_version:
                    continue
                migration(data)
                current_version = t
                break
            else:
                raise ValueError(f"No migration path from {current_version} to {target_version}")
