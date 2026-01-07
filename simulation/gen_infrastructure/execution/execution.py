from __future__ import annotations

from collections import defaultdict, deque
from functools import singledispatchmethod
from itertools import cycle
from typing import TYPE_CHECKING, Callable
from pydantic import BaseModel, Field, computed_field
from abc import abstractmethod

from simulation.gen_infrastructure.activation import (
    Activation,
    ActivationID,
    ActivationMetadata,
    ActivationOutputManager,
    EntityID
)
from simulation.gen_infrastructure.block_merklization_interface import MerklePayload
from simulation.gen_infrastructure.consensus_node import FinalizeBlock, SequenceNumber
from simulation.gen_infrastructure.execution.payloads import OrderProposal, PartialBlock
from simulation.infrastructure.node import NodeOutput
from simulation.infrastructure.payload import Payload
from simulation.gen_infrastructure.processing_unit import ProcessingUnit, MatrixID
from simulation.linked_list import LinkedList
from simulation.partial_output import GradualOutput
from simulation.random_generator import FloatGenerator


if TYPE_CHECKING:
    from simulation.simulation_manager import SimulationManager
    from simulation.gen_infrastructure.cluster import Cluster


class BlockExecutionOutput(BaseModel):
    total_continuations: int = Field(default=0, init=False)
    total_external_activations: int = Field(default=0, init=False)
    begin_time: float = Field(default=-1, init=False)
    end_time: float = Field(default=-1, init=False)
    processing_time: float = Field(default=0.0, init=False)
    idle_time_intervals: list[tuple[float, float]] = Field(
        default_factory=list, init=False, exclude=True
    )
    finalized: bool = Field(default=False, init=False)

    @computed_field
    def total_activations(self) -> int:
        return self.total_continuations + self.total_external_activations

    @computed_field
    def total_time(self) -> float:
        assert 0 <= self.begin_time <= self.end_time
        return self.end_time - self.begin_time

    @computed_field
    def inferred_idle_time(self) -> float:
        return self.total_time - self.processing_time

    def idle_time(self) -> float:
        if not self.idle_time_intervals:
            return 0.0
        return sum(end - start for start, end in self.idle_time_intervals)

    def __getstate__(self):
        """Customize what gets pickled - exclude temporary state fields"""
        state = self.__dict__.copy()
        # Remove fields that shouldn't be serialized
        state.pop("idle_time_intervals", None)
        return state

    def __setstate__(self, state):
        """Customize what gets unpickled - reinitialize excluded fields to defaults"""
        state["idle_time_intervals"] = []
        self.__dict__.update(state)
        # Reinitialize excluded fields to their default values


class ExecutionOutput(NodeOutput, GradualOutput[SequenceNumber, BlockExecutionOutput]):
    @property
    def blocks(self) -> dict[SequenceNumber, BlockExecutionOutput]:
        return self.data

    def _get_savable_criteria(self) -> Callable[[BlockExecutionOutput, SimulationManager], bool]:
        return lambda block_output, simulation_manager: (block_output.end_time >= 0.0)

    def total_processed_activations(self) -> int:
        return sum(block.total_activations for block in self.blocks.values())

    def processing_time(self) -> float:
        return sum(block.processing_time for block in self.blocks.values())


class ExecutionSettings(BaseModel):
    with_continuation_spoilers: bool = Field(default=True)
    with_reordering_entities: bool = Field(default=True)
    node_merklization_time: float = Field(default=0.0)
    parse_order_proposal_time: float = Field(default=0.0)
    create_order_proposal_time: float = Field(default=0.0)
    hash_computation_time: float = Field(default=0.0)
    random_seed: int = Field(default=0xdeadbeef, init=False, description="Random seed for the execution layer")
    continuation_favorable: float = Field(default=0.5, ge=0.0, le=1.0)
    allowed_block_gap_window: int = Field(default=-1, ge=-1)
    causal_compression_disabled: bool = Field(default=False)
    leader_processing_capacity: float = Field(
        default=1.0,
        gt=0.1,
        le=1.0,
        description="Fraction of time the leader is actually processing activations"
    )


class ExecutionNode(ProcessingUnit):
    MERKLE_PLACE_HOLDER = "deadbeef"

    def __init__(self,
                 node_id: MatrixID,
                 cluster: Cluster,
                 simulation_manager: SimulationManager):
        super().__init__(node_id,
                         cluster.intra_cluster_network,
                         simulation_manager)
        self._merklization_handler = self.simulation_manager.non_representative_merklization_class(
            representative_id=cluster.consensus_node.node_id.shard_id,
            message_dispatcher=self._message_dispatcher_intra_cluster,
        )

        self.simulation_manager.output.execution[self.node_id.cluster_id][self.node_id.shard_id] = ExecutionOutput()
        self._SEED = (
            self.node_id.shard_id * self.simulation_manager.settings.n_clusters +
            self.node_id.cluster_id +
            (self.simulation_manager.settings.execution.random_seed ^ self.simulation_manager.settings.global_random_seed)
        ) & 0xFFFFFFFF
        self._random_execution_time_generator = FloatGenerator(
            desired_mean=1.0,
            desired_deviation=self.simulation_manager.settings.activations.same_activation_variance,
            seed=self._SEED,
        )

        self._external_activations_queue: deque[Activation] = deque()
        self._continuations_queue: LinkedList[Activation] = LinkedList()
        self._other_payloads_queue: deque[Payload] = deque()

        self._current_block_number: SequenceNumber = 0
        self._last_time_active: float = 0.0
        self._next_block_to_finalize: SequenceNumber = 0
        self._blocks_to_propose: dict[SequenceNumber, PartialBlock] = defaultdict(PartialBlock)
        self._received_order_proposals: dict[SequenceNumber, OrderProposal] = {}

        self._activation_output_manager = ActivationOutputManager(self.simulation_manager.output.activations)

    @property
    @abstractmethod
    def _is_leader(self) -> bool:
        raise NotImplementedError

    @property
    def output(self) -> ExecutionOutput:
        return self.simulation_manager.output.execution[self.node_id.cluster_id][self.node_id.shard_id]

    @property
    def cluster(self) -> Cluster:
        return self.simulation_manager.matrix.clusters[self.node_id.cluster_id]

    @property
    def _current_output_block(self) -> BlockExecutionOutput:
        return self.output.blocks[self._current_block_number]

    @property
    def _current_partial_block(self) -> PartialBlock:
        return self._blocks_to_propose[self._current_block_number]

    @property
    def _block_to_be_finalized(self) -> PartialBlock:
        return self._blocks_to_propose[self._next_block_to_finalize]

    def __repr__(self):
        return "Execution " + super().__repr__()

    @abstractmethod
    def _assume_role(self) -> None:
        raise NotImplementedError

    def switch_to_class(self, new_class: type[ExecutionNode]) -> None:
        self.__class__ = new_class
        self._assume_role()

    def assign_entities(self, entities: list[EntityID]) -> None:
        self._registered_entities = entities

        self._eligible_external_activations_entities = [
            entity_id for entity_id in entities
            if self.simulation_manager.entities_manager.is_eligible_for_external_activation(entity_id)
        ]
        self._external_activation_entities_iter = cycle(self._eligible_external_activations_entities)

    def expected_all_entities_runtime_per_second(self) -> float:
        return sum(
            self.simulation_manager.entities_manager.expected_entity_runtime_per_second(entity_id)
            for entity_id in self._registered_entities
        )

    @singledispatchmethod
    def _process_payload(self, payload: Payload) -> bool:
        return super()._process_payload(payload)

    def _merklize_block_data(self, block_number: int) -> None:
        assert block_number == self._current_block_number
        payload = MerklePayload(
            block_number=self._current_block_number,
            source_node=self.node_id,
            merkle_hash=self.MERKLE_PLACE_HOLDER,
        )
        self._merklization_handler.send_merklization(payload)

    @_process_payload.register
    def _finalize_block(self, payload: FinalizeBlock) -> bool:
        while self._next_block_to_finalize <= payload.block_number:
            assert self._block_to_be_finalized.execution_done
            assert not self._block_to_be_finalized.finalized

            self._block_to_be_finalized.finalized = True

            current_time = self.simulation_manager.scheduler.get_current_time()
            if self._block_to_be_finalized.am_i_proposer:
                self._activation_output_manager.record_finality_time(
                    block_number=self._next_block_to_finalize,
                    finalized_time=current_time
                )
            elif not self.simulation_manager.flags.record_activations_at_followers:
                assert self._block_to_be_finalized.all_activations == []

            if not self.simulation_manager.flags.save_all_payloads:
                assert not self.simulation_manager.flags.save_all_payloads
                assert self._next_block_to_finalize not in self._received_order_proposals
                assert self._next_block_to_finalize in self._blocks_to_propose
                self._blocks_to_propose.pop(self._next_block_to_finalize)
                self.simulation_manager.memory_cleaner.mark_as_finalized(
                    block_number=self._next_block_to_finalize,
                    shard_id=self.node_id.shard_id
                )
            self._next_block_to_finalize += 1
        return True

    def _send_continuations_in_cluster(self, activation: Activation) -> None:
        for continuation in activation.activation_tree.next_continuations:
            if not continuation.need_to_send:
                assert not self._is_leader
                continue
            shard_id = self.simulation_manager.matrix.entities_to_shard_id[continuation.entity_id]
            continuation_message = Activation.create_from_metadata(continuation)
            continuation_message.parent_payload = activation
            self._message_dispatcher_intra_cluster.send_to_address(
                continuation_message,
                shard_id
            )

    @staticmethod
    def _hash_continuation(activation: Activation) -> ActivationID:
        return activation.activation_tree.activation_id

    def _generate_random_processing_time(self, activation: ActivationMetadata) -> float:
        return self._random_execution_time_generator.next(factor=activation.avg_processing_time)

    def _process_activation(self, activation: Activation) -> bool:
        assert activation is not None
        if self._current_block_number == self.simulation_manager.settings.n_ticks:
            return False

        activation.begin_working_time = self.simulation_manager.scheduler.get_current_time()
        processing_time = self._generate_random_processing_time(activation.activation_tree)
        self.simulation_manager.scheduler.increase_time(processing_time)
        activation.end_working_time = self.simulation_manager.scheduler.get_current_time()
        self._last_time_active = activation.end_working_time
        activation.processed = True
        activation.block_number = self._current_block_number

        self._current_output_block.processing_time += processing_time
        if activation.is_continuation():
            self._current_output_block.total_continuations += 1
        else:
            self._current_output_block.total_external_activations += 1

        self._send_continuations_in_cluster(activation)

        if self.simulation_manager.flags.record_activations_at_followers or self._is_leader:
            self._current_partial_block.all_activations.append(activation)
            return True

        del activation
        return True

    @computed_field
    @property
    def leader_processing_to_idle_factor(self) -> float:
        capacity = self.simulation_manager.settings.execution.leader_processing_capacity
        return (1.0 - capacity) / capacity
