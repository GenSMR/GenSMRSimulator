from __future__ import annotations
from pydantic import Field

from simulation.entities.single_activation_generator import \
    SpecificActivationProfile, \
    UnlinkedActivationGenerator
from simulation.entities.base_entities_settings import EntitiesTopologySettings, TopologyTransactionGenerator
from simulation.gen_infrastructure.activation import ActivationMetadata, EntityID
from simulation.random_generator import IntegerGenerator


class FullMeshTrees(EntitiesTopologySettings):
    """Settings for shard priorities for external activations and continuations."""
    topology_type: str = Field(
        default="full_mesh_trees",
        description="Type of entities topology",
    )
    n_entities: int = Field(
        default=100,
        description="Number of entities in the topology.",
    )
    average_continuations_per_activation: float = Field(default=3.0)
    average_continuation_chain_depth: float = Field(default=5.0)
    single_activation_settings: SpecificActivationProfile = Field(
        default_factory=SpecificActivationProfile,
        description="Settings for generating single activations",
    )

    def is_equivalent_to(self, other: FullMeshTrees) -> bool:
        return (
            self.average_continuations_per_activation == other.average_continuations_per_activation and
            self.average_continuation_chain_depth == other.average_continuation_chain_depth and
            self.single_activation_settings == other.single_activation_settings
        )

    def total_entities(self) -> int:
        return self.n_entities

    def get_topology_class(self) -> type[FullMeshTreesActivationsGenerator]:
        return FullMeshTreesActivationsGenerator

    def single_activation_average_time(self) -> float:
        return self.single_activation_settings.average_runtime

    def expected_activation_per_transaction(self) -> float:
        return 1 + (self.average_continuations_per_activation * self.average_continuation_chain_depth)

    def transaction_average_runtime(self) -> float:
        return self.single_activation_average_time() * self.expected_activation_per_transaction()

    model_config = {
        "discriminator": "topology_type"
    }


class FullMeshTreesActivationsGenerator(TopologyTransactionGenerator):
    BATCH_SIZE = 10000

    def __init__(
        self,
        entity_ids: list[EntityID],
        topology_settings: FullMeshTrees,
    ) -> None:
        super().__init__(
            entity_ids=entity_ids,
            topology_settings=topology_settings,
        )

        self._entity_ids = entity_ids
        self._single_activation_generator = UnlinkedActivationGenerator(
            entity_ids=entity_ids,
            runtime_settings=topology_settings.single_activation_settings,
            seed=self.topology_settings.random_seed,
        )

        self._continuations_per_external_activation = IntegerGenerator(
            mean=self.topology_settings.average_continuations_per_activation,
            seed=self.topology_settings.random_seed + 2,
        )
        self._continuation_chain_depth = IntegerGenerator(
            mean=self.topology_settings.average_continuation_chain_depth,
            seed=self.topology_settings.random_seed + 3,
        )

    @property
    def topology_settings(self) -> FullMeshTrees:
        return self._topology_settings

    def generate_transaction(self, origin: EntityID) -> ActivationMetadata:
        external_activation = self._single_activation_generator.next()

        for _ in range(self._continuations_per_external_activation.next()):
            continuation = self._single_activation_generator.next()
            external_activation.add_next_continuation(continuation)

            for _ in range(self._continuation_chain_depth.next()):
                next_continuation = self._single_activation_generator.next()
                continuation.add_next_continuation(next_continuation)
                continuation = next_continuation

        external_activation.entity_id = origin
        return external_activation

    def is_eligible_for_external_activation(self, entity_id: EntityID) -> bool:
        return True

    def _max_tps(self) -> float:
        """For each role in the topology, compute:
        #{Entities of that role} / {Time spent by that role per transaction}
        return the minimum among these values.
        """
        return self.topology_settings.n_entities / self.topology_settings.transaction_average_runtime()

    def _total_entities_eligible_for_external_activations(self) -> int:
        return self.topology_settings.n_entities

    def assign_entities_to_shards(self, n_shards: int) -> list[list[EntityID]]:
        shards = [[] for _ in range(n_shards)]
        for index, entity_id in enumerate(self._entity_ids):
            shards[index % n_shards].append(entity_id)
        return shards
