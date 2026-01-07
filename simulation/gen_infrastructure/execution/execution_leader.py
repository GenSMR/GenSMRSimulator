from __future__ import annotations
from functools import singledispatchmethod

from simulation.gen_infrastructure.activation import Activation, ExternalActivation
from simulation.gen_infrastructure.execution.execution import BlockExecutionOutput, ExecutionNode
from simulation.gen_infrastructure.execution.payloads import (
    OrderProposal,
    OrderProposalEntry,
    PartialBlock,
    UpdateMinBlockNumber,
)

from simulation.infrastructure.payload import Payload


class ExecutionLeader(ExecutionNode):
    @property
    def _is_leader(self) -> bool:
        return True

    def _assume_role(self) -> None:
        assert self._current_block_number < self.simulation_manager.settings.n_ticks

        self._last_block_number_in_view = self._current_block_number + self.simulation_manager.settings.consensus.blocks_in_view
        while self._incoming_payload:
            self._insert_payload(self._incoming_payload.popleft())
        self._last_time_active = self.simulation_manager.scheduler.get_current_time()
        self._last_block_closing_time = self.simulation_manager.scheduler.get_current_time()
        self._view_number = self._current_block_number // self.simulation_manager.settings.consensus.blocks_in_view \
            if self.simulation_manager.settings.consensus.blocks_in_view > 0 else 0

        self._set_current_block_number(self._current_block_number)

        self._fill_external_activations_queue()

        if not self.simulation_manager.flags.disable_order_proposal:
            self.simulation_manager.scheduler.schedule_later(
                self._build_partial_block,
                self.simulation_manager.settings.tick_interval
            )()

        if self.busy is not None or self.simulation_manager.flags.disable_execution:
            return
        self.simulation_manager.scheduler.schedule_now(self._mark_free)()

    @singledispatchmethod
    def _process_payload(self, payload: Payload) -> bool:
        return super()._process_payload(payload)

    @_process_payload.register
    def _handle_activation(self, activation: Activation) -> bool:
        if self._current_block_number == self.simulation_manager.settings.n_ticks:
            return False
        current_time = self.simulation_manager.scheduler.get_current_time()
        if self.simulation_manager.flags.record_idle_time_intervals and \
           current_time > self._last_time_active:
            self._current_output_block.idle_time_intervals.append((self._last_time_active, current_time))

        assert activation.activation_tree.leader_activation is None, "Activation already executed"

        activation.activation_tree.leader_activation = activation
        if activation.is_continuation():
            activation.initial_payload = activation.parent_payload.initial_payload
        else:
            activation.initial_payload = activation
        self._process_activation(activation)

        activation.initial_payload.leader_activations_executed += 1
        if activation.initial_payload.leader_activations_executed == \
           activation.initial_payload.total_tree_size:
            self.simulation_manager.output.activations.record_guarantee_time(
                activation=activation.initial_payload.activation_tree,
                guarantee_time=activation.end_working_time - activation.initial_payload.arrived_time,
            )

        activation.activation_tree.executed_at_view = self._view_number
        if activation.parent_payload and \
           self.simulation_manager.settings.execution.with_continuation_spoilers and \
           activation.parent_payload.activation_tree.executed_at_view == self._view_number:
            # This is a trick for the simulation only!
            # saves time - if the leader sent the parent activation in this view,
            # then the follower cluster will know (if the message wasn't received yet)
            # that it doesn't need to send the continuation.
            activation.activation_tree.need_to_send = False

        if self.leader_processing_to_idle_factor > 0.0:
            self.simulation_manager.scheduler.increase_time(activation.working_time() * self.leader_processing_to_idle_factor)

        return True

    def _activation_to_order_proposal_entry(self, activation: Activation) -> OrderProposalEntry:
        if activation.is_continuation() and not self.simulation_manager.settings.execution.with_continuation_spoilers:
            return OrderProposalEntry(hashed_continuation=self._hash_continuation(activation),
                                      entity_id=activation.activation_tree.entity_id)
        return OrderProposalEntry(activation_metadata=activation.activation_tree,
                                  entity_id=activation.activation_tree.entity_id)

    def _build_partial_block(self) -> None:
        self._current_partial_block.execution_done = True
        self._current_partial_block.am_i_proposer = True
        self.simulation_manager.matrix.leader_history[self._current_block_number] = self.node_id.cluster_id

        "set begin time and end time."
        "The 'activation ended' counts as being in the previous block, when talking about execution times"
        "The 'last_activation' counts as being in the current block"
        "This is somewhat cheating, as we know in advance the end_working_time"
        "   (which might be in the future, relatively to the current simulation time)"
        if self._current_partial_block.all_activations:
            self._current_output_block.begin_time = self._last_block_closing_time
            self._current_output_block.end_time = self._last_time_active
            assert self._last_time_active == self._current_partial_block.all_activations[-1].end_working_time
            self._last_block_closing_time = self._current_output_block.end_time
            # this can be bigger then the current time, if the last activation surpassed the current time.
            # we include it in the block, as it was started before the block ended.
            # works only in simulation!
        else:
            self._current_output_block.begin_time = self._last_block_closing_time
            self._current_output_block.end_time = self._last_block_closing_time

        if len(self._current_partial_block.all_activations) == 0:
            assert isinstance(self.busy, Activation)

        order_proposal = OrderProposal(
            proposer=self.node_id.cluster_id,
            block_number=self._current_block_number
        )
        order_proposal.ordered_activations = [
            self._activation_to_order_proposal_entry(activation)
            for activation in self._current_partial_block.all_activations
        ]

        self._activation_output_manager.record_arrival_times(
            block_number=self._current_block_number,
            arrival_times=[act.arrived_time for act in self._current_partial_block.all_activations]
        )
        if not self.simulation_manager.settings.execution.with_continuation_spoilers:
            order_proposal.calculate_easy_access_by_entity(self._registered_entities)
        self._message_dispatcher_shard.send_to_all(order_proposal)

        if not self.simulation_manager.flags.record_activations_at_followers:
            self._current_partial_block.all_activations.clear()

        self._merklize_block_data(self._current_block_number)

        self._set_current_block_number(self._current_block_number + 1)
        self.simulation_manager.scheduler.schedule_now(self.cluster.update_block_number)(
            shard_id=self.node_id.shard_id,
            new_block_number=self._current_block_number,
        )

        if self._current_block_number == self.simulation_manager.settings.n_ticks:
            return

        if self._current_block_number == self._last_block_number_in_view:
            self.simulation_manager.scheduler.schedule_now(self.switch_to_class)(self.simulation_manager.follower_execution_class)
            return
        self.simulation_manager.scheduler.schedule_later(self._build_partial_block,
                                                         self.simulation_manager.settings.tick_interval)()

    def _set_current_block_number(self, new_block_number: int) -> None:
        self._current_block_number = new_block_number
        if new_block_number == self.simulation_manager.settings.n_ticks:
            return
        self._blocks_to_propose[self._current_block_number] = PartialBlock()
        self.output.blocks[self._current_block_number] = BlockExecutionOutput()
        self._continuations_queue.update_predicate(
            lambda cont: cont.parent_payload.block_number < self._current_block_number
        )

    def _insert_payload(self, payload: Payload, at_front: bool = False) -> None:
        if not isinstance(payload, Activation):
            if at_front:
                self._other_payloads_queue.appendleft(payload)
                return
            self._other_payloads_queue.append(payload)
            return

        assert at_front is False, "Activations cannot be inserted at front"
        if payload.is_continuation():
            self._continuations_queue.append_end(payload)
        else:
            assert isinstance(payload, ExternalActivation)
            self._external_activations_queue.append(payload)

    def _pop_external_activation(self) -> Activation:
        activation = self._external_activations_queue.popleft()
        self._fill_external_activations_queue()
        return activation

    def _pick_next_payload(self) -> Payload | None:
        if self._other_payloads_queue:
            return self._other_payloads_queue.popleft()
        if self._current_block_number == self.simulation_manager.settings.n_ticks:
            return None
        if len(self._continuations_queue) == 0:
            if not self._external_activations_queue:
                return None
            return self._pop_external_activation()
        if not self._external_activations_queue:
            return self._continuations_queue.pop_head()

        next_cont_node = self._continuations_queue.find_next_match_by_predicate() \
            if self.simulation_manager.settings.execution.causal_compression_disabled \
            else self._continuations_queue.get_head_ref()

        if next_cont_node is None:
            return self._pop_external_activation()

        next_ext = self._external_activations_queue[0]
        current_time = self.simulation_manager.scheduler.get_current_time()

        cont_weight = (
            current_time - next_cont_node._value.arrived_time
        ) * self.simulation_manager.settings.execution.continuation_favorable
        ext_weight = (current_time - next_ext.arrived_time) * (
            1 - self.simulation_manager.settings.execution.continuation_favorable
        )

        if cont_weight > ext_weight:
            return self._continuations_queue.remove(next_cont_node)
        return self._pop_external_activation()

    def _fill_external_activations_queue(self) -> None:
        if not self.simulation_manager.settings.activations.saturate_external_activations:
            return
        if self.simulation_manager.flags.disable_external_activations:
            return

        while len(self._external_activations_queue) < self.simulation_manager.settings.activations.external_activation_pool_size:
            activation_metadata = self.simulation_manager.entities_manager.generate_transaction(
                next(self._external_activation_entities_iter)
            )
            activation = self.simulation_manager.external_activations_manager.create_external_activation(
                activation_metadata=activation_metadata
            )
            activation.arrived_time = self.simulation_manager.scheduler.get_current_time()
            self._external_activations_queue.append(activation)

        assert len(self._external_activations_queue) == self.simulation_manager.settings.activations.external_activation_pool_size

    @_process_payload.register
    def _cant_receive_order_proposal(self, payload: OrderProposal) -> bool:
        assert False, "Leaders should not receive order proposals"

    @_process_payload.register
    def _update_cluster_min_block_number(self, payload: UpdateMinBlockNumber) -> None:
        return True
