from __future__ import annotations
import numpy
from pydantic import BaseModel, Field, computed_field

from simulation.entities.uniform_chains import UniformChainSettings
from simulation.entities.base_entities_settings import TopologyTransactionGenerator
from simulation.entities.full_mesh_topology import FullMeshTrees
from simulation.entities.server_client_topology import ServersClientsEntities
from simulation.gen_infrastructure.activation import ActivationMetadata, EntityID


EntitiesTopologySettingsType = FullMeshTrees | ServersClientsEntities | UniformChainSettings


class EntitiesSettings(BaseModel):
    topologies: list[EntitiesTopologySettingsType] = Field(
        default_factory=lambda: [FullMeshTrees()],
        min_length=1,
        description="List of entities topology settings for different groups of shards",
    )
    entity_ids_seed: int = Field(
        default=42,
        description="Random seed for generating and shuffling entity IDs before assigning them to topologies",
    )

    @computed_field
    @property
    def total_entities(self) -> int:
        return sum(topology.total_entities() for topology in self.topologies)

    def __eq__(self, value: object) -> bool:
        if isinstance(value, EntitiesSettings) and \
           len(self.topologies) == len(value.topologies) == 1 and \
           isinstance(self.topologies[0], FullMeshTrees) and \
           isinstance(value.topologies[0], FullMeshTrees) and \
           self.topologies[0].is_equivalent_to(value.topologies[0]) and \
           self.entity_ids_seed == value.entity_ids_seed:
            return True

        return super().__eq__(value)


class EntitiesManager:
    def __init__(
        self,
        entity_settings: EntitiesSettings,
        global_random_seed: int
    ) -> None:
        entity_id_rng = numpy.random.default_rng(
            entity_settings.entity_ids_seed ^ global_random_seed
        )
        while True:
            self.all_entity_ids: list[int] = list(entity_id_rng.integers(
                low=0,
                high=2**31 - 1,
                size=entity_settings.total_entities
            ))
            if len(self.all_entity_ids) == len(set(self.all_entity_ids)):
                break

        self._topologies: list[TopologyTransactionGenerator] = []
        self._entity_id_to_topology: dict[EntityID, TopologyTransactionGenerator] = {}

        current_index = 0
        for topology_settings in entity_settings.topologies:
            total_entities = topology_settings.total_entities()
            topology_entities = self.all_entity_ids[current_index:current_index + total_entities]
            current_index += total_entities

            topology = topology_settings.get_topology_class()(
                entity_ids=topology_entities,
                topology_settings=topology_settings,
            )
            for entity_id in topology_entities:
                self._entity_id_to_topology[entity_id] = topology
            self._topologies.append(topology)

    @property
    def total_entities(self) -> int:
        return len(self.all_entity_ids)

    def generate_transaction(self, origin: EntityID) -> ActivationMetadata:
        assert origin in self.all_entity_ids, f"Entity ID {origin} not found in any topology"
        topology = self._entity_id_to_topology[origin]
        return topology.generate_transaction(origin)

    def is_eligible_for_external_activation(self, entity_id: EntityID) -> bool:
        topology = self._entity_id_to_topology[entity_id]
        return topology.is_eligible_for_external_activation(entity_id)

    def expected_entity_runtime_per_second(self, entity_id: EntityID) -> float:
        assert entity_id in self.all_entity_ids, f"Entity ID {entity_id} not found in any topology"
        topology = self._entity_id_to_topology[entity_id]
        return topology.external_activation_interval_per_entity()

    def assign_single_entity_to_shard(self, n_shards: int) -> list[list[EntityID]]:
        assert n_shards == self.total_entities, "Number of shards must equal number of entities for single entity assignment"
        return [[entity_id] for entity_id in self.all_entity_ids]
