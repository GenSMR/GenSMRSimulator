from __future__ import annotations
from abc import ABC, abstractmethod
from collections import defaultdict
from numpy.random import default_rng
from time import time
from gc import collect as garbage_collect
import pydantic


from simulation.entities.all_entities_manager import EntitiesManager
from simulation.external_activations_manager import ExternalActivationsManager
from simulation.gen_implementation.block_merklization import (
    MerklizeDirectlyNonRepresentative,
    MerklizeDirectlyRepresentative)
from simulation.gen_implementation.execution.follower_no_spoilers import FollowerNoSpoilers
from simulation.gen_implementation.execution.follower_spoilers import FollowerSpoilers
from simulation.gen_implementation.gen_bft_consensus import GenBft  # noqa: F401
from simulation.gen_implementation.no_consensus import NoConsensus  # noqa: F401
from simulation.gen_infrastructure.activation import ActivationMetadata
from simulation.gen_infrastructure.consensus_node import ConsensusNode, SequenceNumber
from simulation.gen_infrastructure.execution.execution_follower import ExecutionFollower
from simulation.gen_infrastructure.execution.execution_leader import ExecutionLeader
from simulation.gen_infrastructure.processing_unit import ShardID
from simulation.gen_infrastructure.matrix import Matrix
from simulation.infrastructure.message_dispatcher import MessageDispatcher
from simulation.infrastructure.message_dispatcher import FastMessageDispatcher     # noqa: F401
from simulation.results import FullResults
from simulation.schedule_manager.scheduler import Scheduler
from simulation.output import Output, PartialOutput
from simulation.settings import Settings


class SimulationFlags(pydantic.BaseModel):
    gradual_s3_save: bool = pydantic.Field(default=False)
    save_all_payloads: bool = pydantic.Field(default=False)
    disable_order_proposal: bool = pydantic.Field(default=False)
    print_progress: bool = pydantic.Field(default=True)
    disable_execution: bool = pydantic.Field(default=False)
    disable_external_activations: bool = pydantic.Field(default=False)
    record_activations_at_followers: bool = pydantic.Field(default=False)
    record_idle_time_intervals: bool = pydantic.Field(default=False)


class SimulationManager:
    def __init__(
        self,
        settings: Settings = None,
        flags: SimulationFlags = None,
        simulation_saver: SimulationSaver = None,
        blocks_per_save: int = 0
    ) -> None:
        self.scheduler = Scheduler()
        self.settings = settings or Settings()
        self.output = Output()
        self.flags = flags or SimulationFlags()

        self.simulation_saver = simulation_saver
        self.blocks_per_save = blocks_per_save if blocks_per_save > 0 else \
            (400_000 // (self.settings.n_shards * self.settings.n_clusters))
        self.random_location_generator = default_rng(self.settings.locations.random_seed ^
                                                     self.settings.global_random_seed)

        validator_network_class = self.settings.validator_network.network_class()
        self.validator_network = validator_network_class(
            settings=self.settings.validator_network,
            output=self.output.validator_network,
            simulation_manager=self
        )
        self.matrix = Matrix(self)
        for node in self.matrix.get_all_nodes():
            self.validator_network.register_endpoint(
                node_id=node.node_id,
                node=node,
                location=self.matrix.clusters[node.node_id.cluster_id].location
            )

        self.entities_manager = EntitiesManager(self.settings.entities, self.settings.global_random_seed)

        self.memory_cleaner = MemoryCleaner(self)

        if not self.flags.disable_external_activations:
            self.external_activations_manager = ExternalActivationsManager(self.entities_manager, self)

        shards_to_entities = self.entities_manager.assign_single_entity_to_shard(self.settings.n_shards)
        self.matrix.map_entities_to_shards(shards_to_entities)

        current_leader_id = self.matrix.get_current_leader_id()
        for cluster in self.matrix.clusters.values():
            cluster.set_role((current_leader_id == cluster.cluster_id))

        if not self.flags.disable_external_activations and not self.settings.activations.saturate_external_activations:
            self.external_activations_manager.initialize_external_activation_flow()

    @pydantic.computed_field
    @property
    def leader_execution_class(self) -> type[ExecutionLeader]:
        return ExecutionLeader

    @pydantic.computed_field
    @property
    def follower_execution_class(self) -> type[ExecutionFollower]:
        if self.settings.execution.with_continuation_spoilers:
            return FollowerSpoilers
        return FollowerNoSpoilers

    @pydantic.computed_field
    @property
    def consensus_class(self) -> type[ConsensusNode]:
        return self._get_class_by_name(ConsensusNode, self.settings.consensus.class_name)

    @pydantic.computed_field
    @property
    def message_dispatcher_class(self) -> type[MessageDispatcher]:
        return self._get_class_by_name(MessageDispatcher, self.settings.message_dispatcher_class)

    @pydantic.computed_field
    @property
    def representative_merklization_class(self) -> type[MerklizeDirectlyRepresentative]:
        if self.settings.merklization_class == 'Directly':
            return MerklizeDirectlyRepresentative
        raise ValueError(f"Unknown merklization class: {self.settings.merklization_class}")

    @pydantic.computed_field
    @property
    def non_representative_merklization_class(self) -> type[MerklizeDirectlyNonRepresentative]:
        if self.settings.merklization_class == 'Directly':
            return MerklizeDirectlyNonRepresentative
        raise ValueError(f"Unknown merklization class: {self.settings.merklization_class}")

    @staticmethod
    def _get_class_by_name(cls: type, name: str) -> type:
        for node in cls.__subclasses__():
            if node.__name__ == name:
                return node
        raise ValueError(f"Unknown class name: {name}")

    def is_simulation_complete(self) -> bool:
        if self.flags.disable_order_proposal:
            return False
        for cluster in self.matrix.clusters.values():
            if cluster.consensus_node._next_block_number_to_finalize < self.settings.n_ticks:
                return False
            for node in cluster.execution_nodes.values():
                if node._next_block_to_finalize < self.settings.n_ticks:
                    return False
        return True

    def run(self, simulation_time: float = float('inf')) -> float:
        begin_time = time()
        while self.scheduler.execute_next() and \
                self.scheduler.get_current_time() < simulation_time:
            pass
        end_time = time()

        if self.simulation_saver is not None:
            self.simulation_saver.save_leftover_simulation(
                settings=self.settings,
                leftover_output=self.output,
            )
        else:
            self.results = FullResults(
                settings=self.settings,
                output=self.output,
            )

        return end_time - begin_time


class MemoryCleaner:
    def __init__(self, simulation_manager: SimulationManager) -> None:
        self._simulation_manager = simulation_manager
        self._finalized_blocks: dict[tuple[SequenceNumber, ShardID], int] = defaultdict(int)
        self._shards_finalized_per_block: dict[SequenceNumber, int] = defaultdict(int)
        self._next_block_number_to_delete: SequenceNumber = 0

    def mark_as_finalized(self, block_number: SequenceNumber, shard_id: ShardID) -> None:
        if self._simulation_manager.flags.save_all_payloads:
            return

        self._finalized_blocks[(block_number, shard_id)] += 1
        if self._finalized_blocks[(block_number, shard_id)] == self._simulation_manager.settings.n_clusters:
            leader_id = self._simulation_manager.matrix.get_leader_at_block(block_number)
            leader_shard = self._simulation_manager.matrix.clusters[leader_id].execution_nodes[shard_id]
            block = leader_shard._blocks_to_propose[block_number]
            for activation in block.all_activations:
                ActivationMetadata.delete(activation.activation_tree)
                del activation.parent_payload
                del activation.initial_payload
            del leader_shard._blocks_to_propose[block_number]
            del self._finalized_blocks[(block_number, shard_id)]

            self._shards_finalized_per_block[block_number] += 1

        if block_number > self._next_block_number_to_delete:
            return
        while self._shards_finalized_per_block[self._next_block_number_to_delete] == self._simulation_manager.settings.n_shards:
            del self._shards_finalized_per_block[self._next_block_number_to_delete]
            if self._next_block_number_to_delete % 64 == 0:
                garbage_collect()

            self._next_block_number_to_delete += 1

            if self._simulation_manager.simulation_saver is not None and \
               self._next_block_number_to_delete % self._simulation_manager.blocks_per_save == 0:
                partial_output = self._simulation_manager.output.get_partial_output(self._simulation_manager)
                self._simulation_manager.simulation_saver.save_partial_output(partial_output)
                del partial_output
                garbage_collect()


class SimulationSaver(ABC):
    @abstractmethod
    def save_partial_output(self, partial_output: PartialOutput) -> None:
        ...

    @abstractmethod
    def save_leftover_simulation(self, settings: Settings, leftover_output: Output) -> None:
        ...
