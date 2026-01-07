from __future__ import annotations
from collections import defaultdict
from typing import Optional
from pydantic import Field
import pydantic

from simulation.infrastructure.payload import Payload


ActivationID = int
EntityID = int


class StatisticsAccumulator(pydantic.BaseModel):
    n: int = pydantic.Field(default=0, init=False)
    total: float = pydantic.Field(default=0.0, init=False)
    maximum: float = pydantic.Field(default=0.0, init=False)

    def add_sample(self, sample: float) -> None:
        self.n += 1
        self.total += sample
        if sample > self.maximum:
            self.maximum = sample

    def add_many_samples(self, total_samples: int, total_value: float) -> None:
        self.n += total_samples
        self.total += total_value

    def average(self) -> float:
        if self.n == 0:
            return 0.0
        return self.total / self.n


class ActivationsOutput(pydantic.BaseModel):
    guarantee_times: dict[int, StatisticsAccumulator] = pydantic.Field(
        default_factory=lambda: defaultdict(StatisticsAccumulator),
        init=False
    )
    finality_time: StatisticsAccumulator = pydantic.Field(
        default_factory=StatisticsAccumulator,
        init=False
    )

    def record_finality_time(self, arrival_time: float, finalized_time: float) -> None:
        self.finality_time.add_sample(finalized_time - arrival_time)

    def record_guarantee_time(self, activation: ActivationMetadata, guarantee_time: float) -> None:
        deepest_chain_length = activation.deepest_continuation_chain()
        self.guarantee_times[deepest_chain_length].add_sample(guarantee_time)


class ActivationOutputManager:
    def __init__(self, activation_output: ActivationsOutput) -> None:
        self.activation_output = activation_output
        self._recorded_arrival_times: dict[int, tuple[int, float]] = {}

    def record_arrival_times(self, block_number: int, arrival_times: list[float]) -> None:
        self._recorded_arrival_times[block_number] = (len(arrival_times), sum(arrival_times))

    def record_finality_time(self, block_number: int, finalized_time: float) -> None:
        assert block_number in self._recorded_arrival_times
        record = self._recorded_arrival_times.pop(block_number)

        count, total_arrival_time = record
        self.activation_output.finality_time.add_many_samples(
            total_samples=count,
            total_value=count * finalized_time - total_arrival_time
        )


@pydantic.dataclasses.dataclass
class ActivationMetadata:
    avg_processing_time: float
    activation_id: ActivationID
    entity_id: EntityID
    is_continuation: bool = Field(default=False)
    next_continuations: list[ActivationMetadata] = Field(default_factory=list)
    parent_metadata: Optional[ActivationMetadata] = Field(default=None)

    leader_activation: Optional[Activation] = Field(default=None)

    executed_at_view: int = Field(default=-1)
    need_to_send: bool = Field(default=True)

    @property
    def execution_end_time_leader(self) -> float:
        if self.leader_activation is None:
            return -1
        return self.leader_activation.end_working_time

    def is_flow_executed(self) -> bool:
        return all(cont.is_flow_executed() for cont in self.next_continuations) and \
            self.leader_activation is not None

    def total_continuation_tree_size(self) -> int:
        return sum(cont.total_continuation_tree_size() for cont in self.next_continuations) + 1

    def deepest_continuation_chain(self) -> int:
        if not self.next_continuations:
            return 1
        return max(cont.deepest_continuation_chain() for cont in self.next_continuations) + 1

    def last_activation_in_transaction_tree(self) -> ActivationMetadata:
        max_activation = self
        max_value = max_activation.execution_end_time_leader
        for cont in self.next_continuations:
            cont_last = cont.last_activation_in_transaction_tree()
            cont_value = cont_last.execution_end_time_leader
            if cont_value > max_value:
                max_activation = cont_last
                max_value = cont_value
        return max_activation

    def add_next_continuation(self, continuation: ActivationMetadata) -> None:
        assert continuation.parent_metadata is None
        self.next_continuations.append(continuation)
        continuation.is_continuation = True
        continuation.parent_metadata = self

    @classmethod
    def delete(cls, activation: ActivationMetadata) -> None:
        for cont in activation.next_continuations:
            cls.delete(cont)
        activation.next_continuations.clear()
        activation.parent_metadata = None
        activation.leader_activation = None

    def __repr__(self) -> str:
        activation_id_str = str(self.activation_id)[:8]
        if self.is_continuation:
            return f"Cont {activation_id_str}"
        return f"XtAc {activation_id_str}"

    def __str__(self) -> str:
        return self.__repr__()

    def __eq__(self, other: ActivationMetadata) -> bool:
        if other is None:
            return False
        assert isinstance(other, ActivationMetadata)
        return self.activation_id == other.activation_id


@pydantic.dataclasses.dataclass
class Activation(Payload):
    activation_tree: ActivationMetadata
    parent_payload: Optional[Activation] = pydantic.Field(default=None, kw_only=True)
    initial_payload: Optional[ExternalActivation] = pydantic.Field(default=None, kw_only=True)
    block_number: int = pydantic.Field(default=-1, kw_only=True)

    def __repr__(self) -> str:
        return f"{self.activation_tree}"

    def __str__(self) -> str:
        return self.__repr__()

    def __eq__(self, other) -> bool:
        return isinstance(other, Activation) and self.activation_tree == other.activation_tree

    def is_continuation(self) -> bool:
        return self.activation_tree.is_continuation

    @classmethod
    def create_from_metadata(
        cls,
        activation: ActivationMetadata
    ) -> Activation:
        if activation.is_continuation:
            parent_payload = activation.parent_metadata.leader_activation
            initial_payload = parent_payload.initial_payload

            assert parent_payload is not None
            assert initial_payload is not None

            return Activation(
                activation_tree=activation,
                parent_payload=parent_payload,
                initial_payload=initial_payload
            )
        else:
            external_activation = ExternalActivation(activation_tree=activation)
            external_activation.parent_payload = None
            external_activation.initial_payload = external_activation
            external_activation.total_tree_size = activation.total_continuation_tree_size()
            return external_activation


@pydantic.dataclasses.dataclass
class ExternalActivation(Activation):
    total_tree_size: int = pydantic.Field(default=0, init=False, kw_only=True)
    leader_activations_executed: int = pydantic.Field(default=0, init=False, kw_only=True)

    def __repr__(self):
        return super().__repr__()

    def __str__(self):
        return super().__str__()

    def __eq__(self, value):
        return super().__eq__(value)
