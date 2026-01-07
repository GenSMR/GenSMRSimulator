from __future__ import annotations
from functools import singledispatchmethod

import pydantic
from simulation.gen_infrastructure.consensus_node import BlockHash, ConsensusNode, SequenceNumber
from simulation.infrastructure.payload import Payload


@pydantic.dataclasses.dataclass
class NoConsensusBlockProposal(Payload):
    block_number: SequenceNumber
    block_proposal: BlockHash


class NoConsensus(ConsensusNode):
    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        self._received_block_proposals: dict[SequenceNumber, BlockHash] = dict()

    @singledispatchmethod
    def _process_payload(self, payload: Payload) -> bool:
        return super()._process_payload(payload)

    def _propose_block(self, block_number: SequenceNumber, block_proposal: BlockHash):
        order_proposal = NoConsensusBlockProposal(block_proposal=block_proposal,
                                                  block_number=block_number)
        self.broadcast_protocol_message(order_proposal)

    def _cleanup(self, block_number: SequenceNumber) -> None:
        self._received_block_proposals.pop(block_number)
        super()._cleanup(block_number)

    def _ready_to_participate(self, block_number: SequenceNumber) -> None:
        super()._ready_to_participate(block_number=block_number)
        if block_number in self._received_block_proposals:
            self.protocol_success(block_number)

    @_process_payload.register
    def _(self, payload: NoConsensusBlockProposal) -> bool:
        self.simulation_manager.scheduler.increase_time(self.simulation_manager.settings.consensus.process_message_time)
        if payload.block_number in self._received_block_proposals:
            return True
        self._received_block_proposals[payload.block_number] = payload.block_proposal
        if payload.block_number < self._next_expected_block_number:
            self.protocol_success(payload.block_number)
        return True
