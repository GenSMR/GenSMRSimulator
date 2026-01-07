from __future__ import annotations
import numpy
from pydantic import Field
from simulation.entities.base_entities_settings import EntitiesTopologySettings, TopologyTransactionGenerator
from simulation.entities.single_activation_generator import SpecificActivationProfile, UnlinkedActivationGenerator
from simulation.gen_infrastructure.activation import ActivationMetadata, EntityID


class UniformChainSettings(EntitiesTopologySettings):
    """Settings for shard priorities for external activations and continuations."""
    topology_type: str = Field(
        default="uniform_chains",
        description="Type of entities topology",
    )
    n_entities: int = Field(
        default=100,
        description="Number of entities in the topology.",
    )
    max_chain_depth: int = Field(default=20)
    single_activation_settings: SpecificActivationProfile = Field(
        default_factory=SpecificActivationProfile,
        description="Settings for generating single activations",
    )

    def is_equivalent_to(self, other: UniformChainSettings) -> bool:
        return (
            self.max_chain_depth == other.max_chain_depth and
            self.single_activation_settings == other.single_activation_settings
        )

    def total_entities(self) -> int:
        return self.n_entities

    def get_topology_class(self) -> type[UniformChainTopology]:
        return UniformChainTopology

    def single_activation_average_time(self) -> float:
        return self.single_activation_settings.average_runtime

    def expected_activation_per_transaction(self) -> float:
        return (1 + self.max_chain_depth) / 2

    def transaction_average_runtime(self) -> float:
        return self.single_activation_average_time() * self.expected_activation_per_transaction()

    model_config = {
        "discriminator": "topology_type"
    }


class UniformChainTopology(TopologyTransactionGenerator):
    BATCH_SIZE = 10000

    def __init__(
        self,
        entity_ids: list[EntityID],
        topology_settings: UniformChainSettings,
    ) -> None:
        super().__init__(
            entity_ids=entity_ids,
            topology_settings=topology_settings,
        )

        self._entity_ids = entity_ids
        self._random_generator = numpy.random.default_rng(self.topology_settings.random_seed + 1)
        self._single_activation_generator = UnlinkedActivationGenerator(
            entity_ids=entity_ids,
            runtime_settings=topology_settings.single_activation_settings,
            seed=self.topology_settings.random_seed,
        )

    @property
    def topology_settings(self) -> UniformChainSettings:
        return self._topology_settings

    def generate_transaction(self, origin: EntityID) -> ActivationMetadata:
        external_activation = self._single_activation_generator.next()
        external_activation.entity_id = origin

        current_activation = external_activation
        for _ in range(self._random_generator.integers(0, self.topology_settings.max_chain_depth)):
            continuation = self._single_activation_generator.next()
            current_activation.add_next_continuation(continuation)
            current_activation = continuation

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
