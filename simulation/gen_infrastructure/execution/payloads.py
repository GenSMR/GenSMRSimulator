from __future__ import annotations
from typing import Optional
import pydantic
from simulation.gen_infrastructure.activation import Activation, ActivationID, ActivationMetadata, EntityID
from simulation.gen_infrastructure.processing_unit import ValidatorID
from simulation.infrastructure.payload import Payload


@pydantic.dataclasses.dataclass
class OrderProposalEntry:
    # string if for continuations without spoilers
    entity_id: int
    activation_metadata: Optional[ActivationMetadata] = None
    hashed_continuation: Optional[ActivationID] = None
    index_in_entity: Optional[int] = pydantic.Field(default=None, init=False)
    index_in_order_proposal: Optional[int] = pydantic.Field(default=None, init=False)

    model_config = pydantic.ConfigDict(arbitrary_types_allowed=True)

    def can_run_before(self, other: OrderProposalEntry) -> bool:
        """returns whether self can be run before other"""
        return (other is None) or (self.index_in_order_proposal < other.index_in_order_proposal)


@pydantic.dataclasses.dataclass
class OrderProposal(Payload):
    proposer: ValidatorID
    block_number: int
    ordered_activations: list[OrderProposalEntry] = pydantic.Field(default_factory=list)
    order_by_entity: dict[EntityID, list[int]] = pydantic.Field(default_factory=dict, init=False)
    #   order_by_entity[entity_id][idx] = index of the {idx} activation for entity_id in ordered_activations

    def calculate_easy_access_by_entity(self, entities: list[EntityID]) -> None:
        # Initialize order_by_entity after parent constructor
        self.order_by_entity = {entity_id: [] for entity_id in entities}
        index_per_entity = {entity_id: 0 for entity_id in entities}
        for i, entry in enumerate(self.ordered_activations):
            self.order_by_entity[entry.entity_id].append(i)
            entry.index_in_entity = index_per_entity[entry.entity_id]
            entry.index_in_order_proposal = i
            index_per_entity[entry.entity_id] += 1

    def __repr__(self) -> str:
        return f"Order proposal w {len(self.ordered_activations)} act. block {self.block_number}"


@pydantic.dataclasses.dataclass
class UpdateMinBlockNumber(Payload):
    new_block_number: int


@pydantic.dataclasses.dataclass
class PartialBlock:
    all_activations: list[Activation] = pydantic.Field(default_factory=list)
    execution_started: bool = pydantic.Field(default=False)
    execution_done: bool = pydantic.Field(default=False)
    finalized: bool = pydantic.Field(default=False)
    am_i_proposer: bool = pydantic.Field(default=False)
