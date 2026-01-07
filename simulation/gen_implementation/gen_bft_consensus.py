from __future__ import annotations
from collections import defaultdict

from functools import singledispatchmethod

import pydantic

from simulation.gen_infrastructure.consensus_node import ConsensusNode, SequenceNumber
from simulation.infrastructure.payload import Payload
from simulation.gen_infrastructure.processing_unit import ValidatorID


@pydantic.dataclasses.dataclass
class ConsensusPayload(Payload):
    block_number: int
    source_node: ValidatorID

    def __repr__(self):
        return f"{self.payload_type}: block {self.block_number} from {self.source_node}"


@pydantic.dataclasses.dataclass
class Propose(ConsensusPayload):
    block_proposal: str


@pydantic.dataclasses.dataclass
class Prepare(ConsensusPayload):
    pass


@pydantic.dataclasses.dataclass
class Commit(ConsensusPayload):
    pass


@pydantic.dataclasses.dataclass
class GenBftState:
    received_propose: bool = pydantic.Field(default=False)
    prepared_sent: bool = pydantic.Field(default=False)
    commit_sent: bool = pydantic.Field(default=False)

    prepared_nodes: set[ValidatorID] = pydantic.Field(default_factory=set)
    committed_nodes: set[ValidatorID] = pydantic.Field(default_factory=set)


class GenBft(ConsensusNode):
    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        self._pending_messages: dict[SequenceNumber, list[ConsensusPayload]] = defaultdict(list)
        self._block_state_handler: dict[SequenceNumber, GenBftState] = defaultdict(GenBftState)

    @pydantic.computed_field
    @property
    def required_prepare_messages(self) -> int:
        return 2 * self.max_byzantine_nodes + 1

    @pydantic.computed_field
    @property
    def required_commit_messages(self) -> int:
        return self.max_byzantine_nodes + 1

    @singledispatchmethod
    def _process_payload(self, message: Payload) -> bool:
        return super()._process_payload(message)

    def _propose_block(self, block_number: SequenceNumber, block_proposal: str):
        proposal = Propose(block_number=block_number,
                           source_node=self.node_id.cluster_id,
                           block_proposal=block_proposal)
        self.broadcast_protocol_message(proposal, include_self=True)

    def _ready_to_participate(self, block_number: SequenceNumber):
        super()._ready_to_participate(block_number)
        for message in self._pending_messages[block_number]:
            self.receive_payload(message)
        del self._pending_messages[block_number]

    @_process_payload.register
    def _process_propose(self, payload: Propose) -> bool:
        if payload.block_number >= self._next_expected_block_number:
            self._pending_messages[payload.block_number].append(payload)
            return False
        self.simulation_manager.scheduler.increase_time(self.simulation_manager.settings.consensus.process_message_time)
        assert not self._block_state_handler[payload.block_number].received_propose
        self._block_state_handler[payload.block_number].received_propose = True
        self._send_prepare(payload.block_number)
        return True

    @_process_payload.register
    def _process_prepare(self, payload: Prepare) -> bool:
        if payload.block_number >= self._next_expected_block_number:
            self._pending_messages[payload.block_number].append(payload)
            return False
        self.simulation_manager.scheduler.increase_time(self.simulation_manager.settings.consensus.process_message_time)
        block = self._block_state_handler[payload.block_number]
        block.prepared_nodes.add(payload.source_node)
        if len(block.prepared_nodes) >= self.required_prepare_messages:
            self._send_commit(payload.block_number)
        return True

    @_process_payload.register
    def _process_commit(self, payload: Commit) -> bool:
        if payload.block_number >= self._next_expected_block_number:
            self._pending_messages[payload.block_number].append(payload)
            return False
        self.simulation_manager.scheduler.increase_time(self.simulation_manager.settings.consensus.process_message_time)
        block = self._block_state_handler[payload.block_number]
        block.committed_nodes.add(payload.source_node)
        if len(block.committed_nodes) == self.required_commit_messages:
            self.protocol_success(payload.block_number)
        return True

    def _send_prepare(self, block_number: SequenceNumber):
        if self._block_state_handler[block_number].prepared_sent:
            return
        self._block_state_handler[block_number].prepared_sent = True
        prepare = Prepare(block_number=block_number, source_node=self.node_id.cluster_id)
        self.broadcast_protocol_message(prepare)

    def _send_commit(self, block_number: SequenceNumber):
        if self._block_state_handler[block_number].commit_sent:
            return
        self._block_state_handler[block_number].commit_sent = True
        commit = Commit(block_number=block_number, source_node=self.node_id.cluster_id)
        self.broadcast_protocol_message(commit)
