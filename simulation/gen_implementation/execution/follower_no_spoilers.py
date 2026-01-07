from __future__ import annotations
from abc import abstractmethod
from functools import singledispatchmethod
from typing import TYPE_CHECKING

from simulation.gen_infrastructure.activation import Activation, ActivationID, EntityID
from simulation.gen_infrastructure.execution.payloads import OrderProposal, OrderProposalEntry
from simulation.gen_infrastructure.execution.execution_follower import ExecutionFollower
from simulation.infrastructure.payload import Payload


if TYPE_CHECKING:
    from simulation.gen_infrastructure.execution.execution_leader import ExecutionLeader


class FollowerNoSpoilers(ExecutionFollower):
    _received_continuations: list[tuple[ActivationID, Activation]]

    def _assume_role(self) -> None:
        super()._assume_role()
        self._received_continuations = [
            (self._hash_continuation(continuation), continuation)
            for continuation in self._continuations_queue
        ]
        self._order_proposal_manager: OrderProposalManager = self._select_order_proposal_manager()
        self._last_time_active = self.simulation_manager.scheduler.get_current_time()

    def switch_to_class(self, new_class: type[ExecutionLeader]) -> None:
        super().switch_to_class(new_class)
        self._continuations_queue.clear()
        for _, continuation in self._received_continuations:
            self._insert_payload(continuation)

    def _select_order_proposal_manager(self) -> OrderProposalManager:
        if self.simulation_manager.settings.execution.with_reordering_entities:
            return OrPrManagerByEntity()
        return OrPrManagerSequential()

    @singledispatchmethod
    def _process_payload(self, payload: Payload) -> bool:
        return super()._process_payload(payload)

    @_process_payload.register
    def _process_continuation(self, continuation: Activation) -> bool:
        if not continuation.is_continuation():
            return False
        if self._current_block_number >= self.simulation_manager.settings.n_ticks:
            return False
        assert self.simulation_manager.scheduler.get_current_time() >= continuation.parent_payload.end_working_time

        hashed_continuation = self._hash_continuation(continuation)
        if self._order_proposal_manager.receive_continuation(continuation, hashed_continuation):
            self._resume_execution()
        else:
            self._received_continuations.append((hashed_continuation, continuation))
        return False

    def _pre_execution_order_proposal(self):
        order_proposal = self._current_order_proposal
        assert order_proposal is not None
        self._order_proposal_manager.initialize_order_proposal(order_proposal, self._registered_entities)
        self._received_continuations = [
            (hashed_cont, continuation)
            for hashed_cont, continuation in self._received_continuations
            if not self._order_proposal_manager.receive_continuation(continuation, hashed_cont)
        ]
        self._last_time_active = self.simulation_manager.scheduler.get_current_time()

    def _resume_current_order_proposal_execution(self) -> bool:
        if self._order_proposal_manager.is_done():
            return True
        activation = self._order_proposal_manager.fetch_next()
        if activation is None:
            return False
        interval = (self._last_time_active, self.simulation_manager.scheduler.get_current_time())
        if self.simulation_manager.flags.record_idle_time_intervals and \
           interval[1] > interval[0]:
            self._current_output_block.idle_time_intervals.append(interval)
        while activation is not None:
            self._process_activation(activation)
            activation = self._order_proposal_manager.fetch_next()
        return self._order_proposal_manager.is_done()


class OrderProposalManager:
    _order_proposal: OrderProposal
    _found_activations: list[Activation | None]
    _hashes_to_indexes: dict[ActivationID, int]

    def __init__(self):
        self._initialized = False

    @abstractmethod
    def initialize_order_proposal(self, order_proposal: OrderProposal, entity_ids: list[EntityID]):
        pass

    @abstractmethod
    def fetch_next(self) -> Activation:
        pass

    @abstractmethod
    def receive_continuation(self, activation: Activation, hashed_continuation: ActivationID) -> bool:
        pass

    @abstractmethod
    def is_done(self) -> bool:
        pass


class OrPrManagerByEntity(OrderProposalManager):
    _n_entities: int
    _index_per_entity: dict[EntityID, int]
    _entries_returned: int

    def initialize_order_proposal(self, order_proposal: OrderProposal, entity_ids: list[EntityID]):
        self._order_proposal = order_proposal
        self._found_activations = [None] * len(order_proposal.ordered_activations)
        self._index_per_entity = {entity_id: 0 for entity_id in entity_ids}
        self._entries_returned = 0
        self._hashes_to_indexes = {entry.hashed_continuation: index
                                   for index, entry in enumerate(order_proposal.ordered_activations)
                                   if entry.hashed_continuation}
        self._initialized = True

    def fetch_next(self) -> Activation:
        next_entry: OrderProposalEntry = None
        for entity_id in self._index_per_entity.keys():
            entry = self._next_entry_by_entity_id(entity_id)
            if entry and \
                (entry.activation_metadata or self._found_activations[entry.index_in_order_proposal]) and \
                    entry.can_run_before(next_entry):
                next_entry = entry

        if next_entry:
            self._index_per_entity[next_entry.entity_id] += 1
            self._entries_returned += 1
            return Activation.create_from_metadata(next_entry.activation_metadata) \
                if next_entry.activation_metadata \
                else self._found_activations[next_entry.index_in_order_proposal]
        return None

    def _next_entry_by_entity_id(self, entity_id: EntityID) -> OrderProposalEntry:
        """Returns the next entry for a given entity ID,
        if we haven't finished executing all the activations of this entity"""
        entries = self._order_proposal.order_by_entity[entity_id]
        index_in_entity = self._index_per_entity[entity_id]
        if index_in_entity < len(entries):
            return self._order_proposal.ordered_activations[entries[index_in_entity]]

    def receive_continuation(self, activation: Activation, hashed_continuation: ActivationID) -> bool:
        if not self._initialized or self.is_done():
            return False
        if hashed_continuation not in self._hashes_to_indexes:
            return False
        index = self._hashes_to_indexes.pop(hashed_continuation)
        entry: OrderProposalEntry = self._order_proposal.ordered_activations[index]
        self._found_activations[entry.index_in_order_proposal] = activation
        return True

    def is_done(self) -> bool:
        return self._entries_returned == len(self._order_proposal.ordered_activations)


class OrPrManagerSequential(OrderProposalManager):
    _index: int

    def initialize_order_proposal(self, order_proposal: OrderProposal, entity_ids: list[EntityID]):
        self._order_proposal = order_proposal
        self._found_activations = [None] * len(order_proposal.ordered_activations)
        self._hashes_to_indexes = {entry.hashed_continuation: index
                                   for index, entry in enumerate(order_proposal.ordered_activations)
                                   if entry.hashed_continuation}
        self._index = 0
        self._initialized = True

    def fetch_next(self) -> Activation | None:
        if self._index >= len(self._order_proposal.ordered_activations):
            return None
        entry = self._order_proposal.ordered_activations[self._index]
        activation: Activation | None = None
        if entry.activation_metadata:
            activation = Activation.create_from_metadata(entry.activation_metadata)
        elif self._found_activations[entry.index_in_order_proposal]:
            activation = self._found_activations[entry.index_in_order_proposal]
        else:
            return None
        self._index += 1
        return activation

    def receive_continuation(self, activation: 'Activation', hashed_continuation: ActivationID) -> bool:
        if not self._initialized or self.is_done():
            return False
        if hashed_continuation not in self._hashes_to_indexes:
            return False
        index = self._hashes_to_indexes.pop(hashed_continuation)
        entry: OrderProposalEntry = self._order_proposal.ordered_activations[index]
        assert entry.activation_metadata is None
        assert self._found_activations[entry.index_in_order_proposal] is None
        self._found_activations[entry.index_in_order_proposal] = activation
        return True

    def is_done(self) -> bool:
        return self._index >= len(self._order_proposal.ordered_activations)
