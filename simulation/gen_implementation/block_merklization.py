from __future__ import annotations
from typing import TYPE_CHECKING
from simulation.gen_infrastructure.block_merklization_interface import MerklePayload, BlockMerklizationHandler
from simulation.gen_infrastructure.processing_unit import ShardID
from simulation.infrastructure.message_dispatcher import MessageDispatcher


if TYPE_CHECKING:
    from simulation.simulation_manager import SimulationManager


class MerklizeDirectlyRepresentative(BlockMerklizationHandler):
    MERKLIZATION_RESULT_PLACEHOLDER = "deadbeef"

    def __init__(self, simulation_manager: SimulationManager):
        self._received_merklizations = set()
        self.simulation_manager = simulation_manager

    def receive_merklization(self, payload: MerklePayload):
        assert payload.source_node.shard_id not in self._received_merklizations
        self._received_merklizations.add(payload.source_node.shard_id)

    def is_ready(self) -> bool:
        return len(self._received_merklizations) >= self.simulation_manager.settings.n_shards

    def total_cluster_merklization(self) -> str:
        assert self.is_ready()
        total_merklization_time = self.simulation_manager.settings.execution.hash_computation_time * \
            len(self._received_merklizations)
        self.simulation_manager.scheduler.increase_time(total_merklization_time)
        return self.MERKLIZATION_RESULT_PLACEHOLDER

    def send_merklization(self, payload: MerklePayload):
        raise RuntimeError("Representative nodes should not send merklization payloads")


class MerklizeDirectlyNonRepresentative(BlockMerklizationHandler):
    def __init__(
        self,
        representative_id: ShardID,
        message_dispatcher: MessageDispatcher[ShardID]
    ) -> None:
        self._representative_id = representative_id
        self._message_dispatcher = message_dispatcher

    def send_merklization(self, payload: MerklePayload):
        self._message_dispatcher.send_to_address(payload, self._representative_id)

    def receive_merklization(self, payload: MerklePayload):
        raise RuntimeError("Non-representative nodes should not receive merklization payloads")

    def is_ready(self) -> bool:
        raise RuntimeError("Non-representative nodes should not check readiness for merklization")

    def total_cluster_merklization(self) -> str:
        raise RuntimeError("Non-representative nodes should not compute total cluster merklization")
