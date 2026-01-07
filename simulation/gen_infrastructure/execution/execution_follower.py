from abc import abstractmethod
from functools import singledispatchmethod

from simulation.gen_infrastructure.execution.execution import BlockExecutionOutput, ExecutionNode
from simulation.gen_infrastructure.execution.payloads import (
    OrderProposal,
    UpdateMinBlockNumber
)
from simulation.infrastructure.payload import Payload


class ExecutionFollower(ExecutionNode):
    @property
    def _is_leader(self) -> bool:
        return False

    def _assume_role(self) -> None:
        self._external_activations_queue.clear()
        for payload in self._other_payloads_queue:
            self._insert_payload(payload)
        self._other_payloads_queue.clear()
        for payload in self._continuations_queue:
            self._insert_payload(payload)
        self._continuations_queue.clear()

    @singledispatchmethod
    def _process_payload(self, payload: Payload) -> bool:
        return super()._process_payload(payload)

    @property
    def _current_order_proposal(self) -> OrderProposal | None:
        return self._received_order_proposals.get(self._current_block_number, None)

    def _resume_execution(self):
        while True:
            if self._current_order_proposal is None:
                return
            assert not self._current_partial_block.execution_done
            if self.simulation_manager.settings.execution.allowed_block_gap_window >= 0 and \
               (self._current_block_number >
                    self.cluster.earliest_block_number +
                    self.simulation_manager.settings.execution.allowed_block_gap_window):
                """If this follower is too far ahead, wait for others to catch up."""
                return
            if not self._current_partial_block.execution_started:
                self.output.blocks[self._current_block_number] = BlockExecutionOutput()
                self._current_output_block.begin_time = self.simulation_manager.scheduler.get_current_time()
                self._pre_execution_order_proposal()
                self._current_partial_block.execution_started = True
            if not self._resume_current_order_proposal_execution():
                return
            self._current_partial_block.execution_done = True
            self._current_output_block.end_time = self.simulation_manager.scheduler.get_current_time()
            self._merklize_block_data(self._current_block_number)

            del self._received_order_proposals[self._current_block_number]

            self._current_block_number += 1
            self.simulation_manager.scheduler.schedule_now(self.cluster.update_block_number)(
                shard_id=self.node_id.shard_id,
                new_block_number=self._current_block_number,
            )
            if self._current_block_number == self.simulation_manager.settings.n_ticks:
                return

    def _pre_execution_order_proposal(self) -> None:
        pass

    @abstractmethod
    def _resume_current_order_proposal_execution(self) -> bool:
        pass

    @_process_payload.register
    def _process_order_proposal(self, order_proposal: OrderProposal) -> bool:
        parse_time = self.simulation_manager.settings.execution.parse_order_proposal_time
        self.simulation_manager.scheduler.increase_time(parse_time)
        assert order_proposal.block_number not in self._received_order_proposals
        self._received_order_proposals[order_proposal.block_number] = order_proposal
        if self._current_block_number == order_proposal.block_number:
            self._resume_execution()
        return True

    @_process_payload.register
    def _update_cluster_min_block_number(self, payload: UpdateMinBlockNumber) -> bool:
        self._resume_execution()
        return True
