from __future__ import annotations
from collections import defaultdict
from copy import copy
import dataclasses
import json
from typing import Any, Self, Type, Union
from pydantic import Field, model_validator
from pydantic_settings import (
    BaseSettings,
    JsonConfigSettingsSource,
    PydanticBaseSettingsSource,
    SettingsConfigDict,
)

from simulation.entities.all_entities_manager import EntitiesSettings
from simulation.entities.full_mesh_topology import FullMeshTrees
from simulation.entities.single_activation_generator import GeneralActivationsSettings
from simulation.infrastructure.networks.constant_latency import ConstantLatencySettings
from simulation.infrastructure.networks.continent_latency import ContinentalLatencySettings
from simulation.infrastructure.networks.lognormal_distribution_latency import LogNormalLatencySettings
from simulation.versioned_objects import MigrationRegistry, SchemaVersion, VersionedModel
from simulation.gen_infrastructure.consensus_node import ConsensusSettings
from simulation.gen_infrastructure.execution.execution import ExecutionSettings
from simulation.infrastructure.networks.continent_latency_manager import LocationSettings
from typing import Final


SECOND: Final[int] = 1000
NetworkSettingsType = Union[ContinentalLatencySettings, LogNormalLatencySettings, ConstantLatencySettings]


class Settings(BaseSettings, VersionedModel):
    @classmethod
    def get_current_version(cls) -> SchemaVersion:
        """Get the current version for this model class"""
        return SchemaVersion.V2_4_0

    @classmethod
    def get_migration_registry(cls):
        return settings_migration_registry

    global_random_seed: int = Field(
        default=0xDEADBEEF,
        description="Global random seed for the simulation"
    )

    ticks_per_second: int = Field(
        default=100,
        ge=1,
        init=False
    )

    n_clusters: int = Field(default=7, ge=4)
    n_shards: int = Field(default=10, ge=2)
    n_ticks: int = Field(default=200, ge=10)
    shard_id_seed: int = Field(default=0x12345678, description="Random seed for shard ID generation")

    message_dispatcher_class: str = Field(default="FastMessageDispatcher")
    merklization_class: str = Field(default="Directly")
    execution: ExecutionSettings = Field(default_factory=ExecutionSettings)
    consensus: ConsensusSettings = Field(default_factory=ConsensusSettings)
    locations: LocationSettings = Field(default_factory=LocationSettings)

    activations: GeneralActivationsSettings = Field(default_factory=GeneralActivationsSettings)
    entities: EntitiesSettings = Field(
        default_factory=EntitiesSettings,
        description="Settings for the topology of entities (shards) in the simulation"
    )

    @model_validator(mode="after")
    def set_entities_default(self) -> Self:
        # If entities is not set, create a default using n_shards
        if len(self.entities.topologies) == 1 and \
           isinstance(self.entities.topologies[0], FullMeshTrees):
            self.entities.topologies[0].n_entities = self.n_shards
        return self

    validator_network: NetworkSettingsType = Field(
        default=ContinentalLatencySettings(
            random_seed=0x52342,
            extremely_deterministic=False,
        )
    )
    intra_cluster_network: NetworkSettingsType = Field(
        default=LogNormalLatencySettings(
            random_seed=0x95B6,
            extremely_deterministic=False,
            average_latency=0.15,
            variance_multiplier=0.06,
        )
    )

    @model_validator(mode="after")
    def check_n_shards_consistency(self) -> Self:
        if self.n_shards == self.entities.total_entities:
            return self
        raise ValueError(
            f"n_shards should match total entities:\n"
            f"n_shards={self.n_shards}\n"
            f"total_entities={self.entities.total_entities}"
        )

    @property
    def average_potential_throughput(self) -> float:
        if len(self.entities.topologies) != 1:
            raise NotImplementedError("Average potential throughput is only implemented for a single topology.")
        topology = self.entities.topologies[0]
        return SECOND / topology.single_activation_average_time() * self.n_shards

    @property
    def tick_interval(self) -> float:
        return SECOND / self.ticks_per_second

    model_config = SettingsConfigDict(
        json_file="config/settings.json",
    )

    @classmethod
    def settings_customise_sources(
        cls,
        settings_cls: Type[BaseSettings],
        init_settings: PydanticBaseSettingsSource,
        env_settings: PydanticBaseSettingsSource,
        dotenv_settings: PydanticBaseSettingsSource,
        file_secret_settings: PydanticBaseSettingsSource,
    ) -> tuple[PydanticBaseSettingsSource, ...]:
        # Only use init_settings and dotenv_settings (.env file)
        # Remove env_settings to disable system environment variables
        return (init_settings, JsonConfigSettingsSource(settings_cls))

    def summary(self) -> str:
        return (
            f"{self.n_clusters} clusters, {self.n_shards} shards\n"
            f"{self.n_ticks} ticks\n"
            f"using spoilers: {self.execution.with_continuation_spoilers}\n"
            f"view length {self.consensus.blocks_in_view} blocks\n"
        )


settings_migration_registry = MigrationRegistry()


@Settings.migration_method(SchemaVersion.NO_VERSION, SchemaVersion.V1_0_0)
def migrate_settings_NoVersion_to_V1_0_0(data: dict[str, Any]) -> None:
    assert type(data['cluster_locations']) is dict
    if 'cluster_locations' in data['cluster_locations']:
        locations = data['cluster_locations']['cluster_locations']
        assert type(locations) is dict
        new_locations = defaultdict(int)
        for continent in locations.values():
            new_locations[continent] += 1
        data['cluster_locations'] = dict(new_locations)


@Settings.migration_method(SchemaVersion.V1_0_0, SchemaVersion.V1_1_0)
def migrate_settings_V1_0_0_to_V1_1_0(data: dict[str, Any]) -> None:
    data['execution']['allowed_block_gap_window'] = -1


@Settings.migration_method(SchemaVersion.V1_1_0, SchemaVersion.V1_2_0)
def migrate_settings_V1_1_0_to_V1_2_0(data: dict[str, Any]) -> None:
    del data['aggressive_cleanup']
    del data['output_to_file']
    del data['cleanup_data']
    del data['output_to_console']
    del data['name']
    data.pop('description', None)


@Settings.migration_method(SchemaVersion.V1_2_0, SchemaVersion.V1_3_0)
def migrate_settings_V1_2_0_to_V1_3_0(data: dict[str, Any]) -> None:
    if 'activations' not in data:
        return
    if not isinstance(data['activations'], dict):
        return
    activations: dict[str, Any] = data['activations']
    activations.pop('use_continuation_distribution', None)
    activations.pop('continuation_distribution', None)


@Settings.migration_method(SchemaVersion.V1_3_0, SchemaVersion.V1_4_0)
def migrate_settings_V1_3_0_to_V1_4_0(data: dict[str, Any]) -> None:
    data.pop('disable_normal_activity', None)
    data['execution']['leader_processing_capacity'] = 1.0


@Settings.migration_method(SchemaVersion.V1_4_0, SchemaVersion.V1_5_0)
def migrate_settings_V1_4_0_to_V1_5_0(data: dict[str, Any]) -> None:
    for network in ['intra_cluster_network', 'validator_network']:
        data[network]['extremely_deterministic'] = False


@Settings.migration_method(SchemaVersion.V1_5_0, SchemaVersion.V1_6_0)
def migrate_settings_V1_5_0_to_V1_6_0(data: dict[str, Any]) -> None:
    validator_network: dict[str, Any] = data['validator_network']
    intra_cluster_network: dict[str, Any] = data['intra_cluster_network']

    validator_network.pop('average_latency', None)
    validator_network.pop('variance_multiplier', None)
    validator_network.pop('variance', None)
    validator_network.pop('max_drop_probability', None)
    intra_cluster_network.pop('max_drop_probability', None)

    validator_network['random_type'] = 'continental'
    intra_cluster_network['random_type'] = 'log_normal'


@Settings.migration_method(SchemaVersion.V1_6_0, SchemaVersion.V2_0_0)
def migrate_settings_V1_6_0_to_V2_0_0(data: dict[str, Any]) -> None:
    data['locations'] = {
        "random_seed": 0xDEADBEEF,
        "continents": data.pop('cluster_locations', {})
    }
    data['shard_id_seed'] = 0x12345678


@Settings.migration_method(SchemaVersion.V2_0_0, SchemaVersion.V2_1_0)
def migrate_settings_V2_0_0_to_V2_1_0(data: dict[str, Any]) -> None:
    if not all(x == 1.0 for x in data['shard_priorities']['external_activation_priorities']):
        raise RuntimeError(
            "Cannot migrate settings with non-uniform external activation priorities "
            "to the new entities topology format"
        )
    if not all(x == 1.0 for x in data['shard_priorities']['continuation_priorities']):
        raise RuntimeError(
            "Cannot migrate settings with non-uniform external activation priorities "
            "to the new entities topology format"
        )

    data['entities'] = {
        "topologies": [
            {
                "topology_type": "full_mesh_trees",
                "n_entities": 0,
                "average_continuations_per_activation": data['activations']['average_continuations_per_activation'],
                "average_continuation_chain_depth": data['activations']['average_continuation_chain_depth'],
                "single_activation_settings": {
                    "average_runtime": data['activations']['average_runtime'],
                    "runtime_variance": data['activations']['runtime_variance'],
                    "same_activation_variance": data['activations']['same_activation_variance'],
                }
            }
        ],
        "entity_ids_seed": 42,
    }

    data.pop('shard_priorities', None)

    data['activations'].pop('average_continuations_per_activation', None)
    data['activations'].pop('average_continuation_chain_depth', None)
    data['activations'].pop('entities_per_node', None)
    data['activations'].pop('average_runtime', None)
    data['activations'].pop('runtime_variance', None)
    data['activations'].pop('same_activation_variance', None)

    data['activations'].pop('id_length', None)
    data['activations'].pop('max_activation_size', None)
    data['activations'].pop('random_seed', None)

    data.pop('entities_per_node', None)
    data.pop('activations_per_node_per_second', None)


@Settings.migration_method(SchemaVersion.V2_1_0, SchemaVersion.V2_2_0)
def migrate_settings_V2_1_0_to_V2_2_0(data: dict[str, Any]) -> None:
    data.pop('random_seed', None)


@Settings.migration_method(SchemaVersion.V2_2_0, SchemaVersion.V2_3_0)
def migrate_settings_V2_2_0_to_V2_3_0(data: dict[str, Any]) -> None:
    data['activations']['external_activation_time_random_seed'] = 0x12345678


@Settings.migration_method(SchemaVersion.V2_3_0, SchemaVersion.V2_4_0)
def migrate_settings_V2_3_0_to_V2_4_0(data: dict[str, Any]) -> None:
    data['execution'].pop('time_until_idle', None)
    data['execution']['causal_compression_disabled'] = False


@dataclasses.dataclass
class IterableSettingsValue:
    parent_dict: dict[str, Any]
    key: str
    optional_values: list[Any]


class TooManySettingsCombinationsError(Exception):
    MAX_COMBINATIONS: Final[int] = 1000


def _recursive_iterable_values_finder(almost_settings_json: dict[str, Any]) -> list[IterableSettingsValue]:
    """Recursively find all iterable values in a nested dictionary."""
    all_iterable_values: list[IterableSettingsValue] = []
    for key, value in almost_settings_json.items():
        if type(key) is not str:
            raise RuntimeError("JSON keys must be strings")
        if key == "":
            raise ValueError("JSON keys cannot be empty strings")
        if key[0] == "$":
            if not isinstance(value, list):
                raise ValueError(f"Optional setting {key} must be a list")
            all_iterable_values.append(IterableSettingsValue(
                parent_dict=almost_settings_json,
                key=key[1:],
                optional_values=value
            ))
        if isinstance(value, dict):
            all_iterable_values.extend(_recursive_iterable_values_finder(value))
        if isinstance(value, list):
            for item in value:
                if isinstance(item, dict):
                    all_iterable_values.extend(_recursive_iterable_values_finder(item))

    return all_iterable_values


def _recursive_generate_all_settings(
    almost_settings_json: dict[str, Any],
    all_iterable_entries: list[IterableSettingsValue],
    current_chosen_values: dict[str, Any]
) -> list[tuple[Settings, dict[str, Any]]]:
    """Recursively generate all combinations of settings."""
    if all_iterable_entries == []:
        return [(Settings(**almost_settings_json), copy(current_chosen_values))]

    current_entry: IterableSettingsValue = all_iterable_entries[0]
    settings_list: list[Settings] = []
    for value in current_entry.optional_values:
        current_entry.parent_dict[current_entry.key] = value
        current_chosen_values[current_entry.key] = value
        settings_list.extend(
            _recursive_generate_all_settings(
                almost_settings_json,
                all_iterable_entries[1:],
                current_chosen_values=current_chosen_values
            )
        )
    return settings_list


def define_all_settings(settings_text: str) -> list[tuple[Settings, dict[str, Any]]]:
    """Define all simulation settings from a JSON string."""
    almost_settings_json: dict[str, Any] = json.loads(settings_text)

    all_iterable_entries = _recursive_iterable_values_finder(almost_settings_json)
    for entry in all_iterable_entries:
        del entry.parent_dict[f"${entry.key}"]

    total_combinations = 1
    for entry in all_iterable_entries:
        total_combinations *= len(entry.optional_values)
    if total_combinations > TooManySettingsCombinationsError.MAX_COMBINATIONS:
        raise TooManySettingsCombinationsError(
            f"Too many settings combinations: {total_combinations}"
        )

    all_settings = _recursive_generate_all_settings(
        almost_settings_json=almost_settings_json,
        all_iterable_entries=all_iterable_entries,
        current_chosen_values={}
    )

    return all_settings
