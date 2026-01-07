from __future__ import annotations
from abc import abstractmethod
from collections import defaultdict
from functools import singledispatchmethod
from typing import TYPE_CHECKING, Callable
import numpy
from pydantic import BaseModel, Field, computed_field
import pydantic

from simulation.gen_implementation.block_merklization import MerklizeDirectlyRepresentative
from simulation.gen_infrastructure.execution.payloads import UpdateMinBlockNumber
from simulation.gen_infrastructure.processing_unit import ProcessingUnit, MatrixID
from simulation.infrastructure.node import NodeOutput
from simulation.infrastructure.payload import Payload
from simulation.gen_infrastructure.block_merklization_interface import MerklePayload
from simulation.gen_infrastructure.leader_picker import LeaderPicker
from simulation.partial_output import GradualOutput


if TYPE_CHECKING:
    from simulation.simulation_manager import SimulationManager
    from simulation.gen_infrastructure.cluster import Cluster


SequenceNumber = int
BlockHash = str


class ConsensusSettings(BaseModel):
    class_name: str = Field(default="GenBft")
    blocks_in_view: int = Field(
        default=0,
        ge=0,
        description="Number of blocks for which leaders are picked in a rotating manner, "
                    "0 value means no rotation and the same leader for all blocks"
    )
    process_message_time: float = Field(default=0.1)
    # if a future block is finalized before its predecessor, should we finalize them in advance?
    finalize_history: bool = Field(default=True, description="Can we finalize a future block and all its predecessors")


class ConsensusBlockOutput(BaseModel):
    start_consensus: float = Field(default=-1)
    end_consensus: float = Field(default=-1)
    finalized: bool = Field(default=False)

    @computed_field
    @property
    def finalization_time(self) -> float:
        assert self.finalized
        return self.end_consensus - self.start_consensus


class ConsensusOutput(NodeOutput, GradualOutput[SequenceNumber, ConsensusBlockOutput]):
    @property
    def blocks(self) -> dict[SequenceNumber, ConsensusBlockOutput]:
        return self.data

    def _get_savable_criteria(self) -> Callable[[ConsensusBlockOutput, SimulationManager], bool]:
        return lambda block_output, simulation_manager: block_output.finalized

    def average_finalization_time(self) -> float:
        return float(numpy.average([block.finalization_time for block in self.blocks.values()]))


@pydantic.dataclasses.dataclass
class FinalizeBlock(Payload):
    block_number: SequenceNumber

    def __repr__(self) -> str:
        return f"FinalizeBlock for block {self.block_number}"


class ConsensusNode(ProcessingUnit):
    SHARD_ID = 0

    def __init__(self,
                 node_id: MatrixID,
                 cluster: Cluster,
                 simulation_manager: SimulationManager):
        super().__init__(node_id,
                         cluster.intra_cluster_network,
                         simulation_manager)
        self.simulation_manager.output.consensus[self.node_id.cluster_id] = ConsensusOutput()
        self._merkle_handlers: dict[SequenceNumber, MerklizeDirectlyRepresentative] = defaultdict(self._create_merkle_handler)

        # all blocks < this are executed completely
        # sometimes, a "future" block is ready before the current one, only due to intra-cluster latency
        self._next_expected_block_number: SequenceNumber = 0
        self._next_block_number_to_finalize: SequenceNumber = 0
        if not self.simulation_manager.settings.consensus.finalize_history:
            self._successful_blocks: set[SequenceNumber] = set()
        self.max_byzantine_nodes = (simulation_manager.settings.n_clusters - 1) // 3
        self.leader_picker = LeaderPicker(simulation_manager)

    def is_leader(self) -> bool:
        return self.simulation_manager.matrix.cluster_ids[self.leader_picker.current_leader_index] == self.node_id.cluster_id

    @property
    def output(self) -> ConsensusOutput:
        return self.simulation_manager.output.consensus[self.node_id.cluster_id]

    def _cleanup(self, block_number: SequenceNumber) -> None:
        self._merkle_handlers.pop(block_number)

    def _create_merkle_handler(self) -> None:
        return self.simulation_manager.representative_merklization_class(self.simulation_manager)

    @singledispatchmethod
    def _process_payload(self, payload: Payload) -> bool:
        return super()._process_payload(payload)

    @_process_payload.register
    def _process_merklization(self, payload: MerklePayload) -> bool:
        block_number = payload.block_number
        assert block_number >= self._next_expected_block_number
        merkle_handler = self._merkle_handlers[block_number]
        merkle_handler.receive_merklization(payload)

        if block_number > self._next_expected_block_number:
            return True
        while self._next_expected_block_number < self.simulation_manager.settings.n_ticks and \
                self._merkle_handlers[self._next_expected_block_number].is_ready():
            self._ready_to_participate(self._next_expected_block_number)
        return True

    def broadcast_protocol_message(self, payload: Payload, include_self: bool = True) -> None:
        self._message_dispatcher_shard.send_to_all(payload)
        if include_self:
            self.receive_payload(payload)

    @abstractmethod
    def _propose_block(self, block_number: SequenceNumber, block_proposal: BlockHash) -> None:
        ...

    def _ready_to_participate(self, block_number: SequenceNumber) -> None:
        assert self._next_expected_block_number == block_number, """should iterate over the blocks consecutively"""

        block_proposal = self._merkle_handlers[block_number].total_cluster_merklization()
        self.output.blocks[block_number] = ConsensusBlockOutput()
        self.output.blocks[block_number].start_consensus = self.simulation_manager.scheduler.get_current_time()
        if self.is_leader() and self.leader_picker.is_block_number_in_view(block_number):
            self._propose_block(block_number=block_number, block_proposal=block_proposal)
            if self.simulation_manager.flags.print_progress:
                print(f"Leader {self.node_id.cluster_id} proposed block {block_number}", end='\r')
            self.simulation_manager.output.leader_id.ids[block_number] = self.node_id.cluster_id
            self.simulation_manager.matrix.leader_history[block_number] = self.node_id.cluster_id

        self._next_expected_block_number += 1
        if self.leader_picker.is_block_number_in_view(self._next_expected_block_number):
            return
        if self._next_expected_block_number == self.simulation_manager.settings.n_ticks:
            return
        self.leader_picker.next_leader()
        if self.is_leader():
            self.simulation_manager.scheduler.schedule_now(self._become_leader)()

    def protocol_success(self, block_number: SequenceNumber) -> None:
        assert block_number < self._next_expected_block_number
        """This is a fancy name for "the consensus protocol has finished for this block".
        The important distinction is that the protocol can be successful for a future block
        before it is successful for the current block"""
        if self.simulation_manager.settings.consensus.finalize_history:
            # finalize all blocks up to and including this one
            while self._next_block_number_to_finalize <= block_number:
                self._finalize_next_block_execution()
        else:
            # finalize only this block if it is the next one, and proceed to finalize future blocks
            assert block_number >= self._next_block_number_to_finalize
            self._successful_blocks.add(block_number)
            while self._next_block_number_to_finalize in self._successful_blocks:
                self._successful_blocks.remove(self._next_block_number_to_finalize)
                self._finalize_next_block_execution()

    def _finalize_next_block_execution(self) -> None:
        assert self._merkle_handlers[self._next_block_number_to_finalize].is_ready()
        block_number = self._next_block_number_to_finalize

        self.output.blocks[block_number].end_consensus = self.simulation_manager.scheduler.get_current_time()
        self.output.blocks[block_number].finalized = True
        finalize_block_payload = FinalizeBlock(block_number=block_number)
        self._message_dispatcher_intra_cluster.send_to_all(finalize_block_payload)
        if not self.simulation_manager.flags.save_all_payloads:
            self._cleanup(block_number)

        self._next_block_number_to_finalize += 1

    def _become_leader(self) -> None:
        cluster = self.simulation_manager.matrix.get_cluster(self.node_id.cluster_id)
        for node in cluster.execution_nodes.values():
            node.switch_to_class(self.simulation_manager.leader_execution_class)
        self.simulation_manager.matrix.current_leader_index = self.leader_picker.current_leader_index

    @_process_payload.register
    def _process_block_number_update(self, payload: UpdateMinBlockNumber) -> bool:
        return False
