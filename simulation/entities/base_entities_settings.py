from __future__ import annotations
from abc import ABC, abstractmethod
from pydantic import BaseModel, Field

from simulation.gen_infrastructure.activation import ActivationMetadata, EntityID


class EntitiesTopologySettings(BaseModel, ABC):
    topology_type: str
    random_seed: int = Field(default=0xabcdef01, description="Random seed for shard topology")

    @abstractmethod
    def total_entities(self) -> int:
        ...

    @abstractmethod
    def get_topology_class(self) -> type[TopologyTransactionGenerator]:
        ...

    @abstractmethod
    def single_activation_average_time(self) -> float:
        ...

    @abstractmethod
    def transaction_average_runtime(self) -> float:
        ...

    @abstractmethod
    def expected_activation_per_transaction(self) -> float:
        ...

    model_config = {
        "discriminator": "topology_type"
    }


class TopologyTransactionGenerator(ABC):
    def __init__(
        self,
        entity_ids: list[EntityID],
        topology_settings: EntitiesTopologySettings,
    ) -> None:
        self._topology_settings = topology_settings

    @property
    def topology_settings(self) -> EntitiesTopologySettings:
        return self._topology_settings

    @abstractmethod
    def generate_transaction(self, origin: EntityID) -> ActivationMetadata:
        ...

    @abstractmethod
    def is_eligible_for_external_activation(self, entity_id: EntityID) -> bool:
        ...

    @abstractmethod
    def assign_entities_to_shards(self, n_shards: int) -> list[list[EntityID]]:
        ...

    @abstractmethod
    def _max_tps(self) -> float:
        """For each role in the topology, compute:
        #{Entities of that role} / {Time spent by that role per transaction}
        return the minimum among these values.
        """
        ...

    @abstractmethod
    def _total_entities_eligible_for_external_activations(self) -> int:
        ...

    def external_activation_interval_per_entity(self) -> float:
        """For each role, we desire that
        {#TPS} / {#Entities of that role} = 1 / {Time between external activations for that role}"""
        return self._total_entities_eligible_for_external_activations() / self._max_tps()
