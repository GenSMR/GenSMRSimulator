
from __future__ import annotations
from typing import TYPE_CHECKING
import dataclasses

from simulation.infrastructure.networks.networks import NetworkID
from simulation.infrastructure.node import Node


if TYPE_CHECKING:
    from simulation.infrastructure.networks.networks import Network
    from simulation.simulation_manager import SimulationManager
    from simulation.infrastructure.message_dispatcher import MessageDispatcher


ValidatorID = int
ShardID = int


@dataclasses.dataclass(frozen=True)
class MatrixID(NetworkID):
    shard_id: ShardID
    cluster_id: ValidatorID


class ProcessingUnit(Node):
    def __init__(self,
                 node_id: MatrixID,
                 intra_cluster_network: Network,
                 simulation_manager: SimulationManager) -> None:
        super().__init__(simulation_manager)
        self.node_id = node_id

        self._message_dispatcher_shard: MessageDispatcher[ValidatorID] = self.simulation_manager.message_dispatcher_class(
            self.node_id,
            self.simulation_manager.validator_network,
        )
        self._message_dispatcher_intra_cluster: MessageDispatcher[ShardID] = self.simulation_manager.message_dispatcher_class(
            self.node_id,
            intra_cluster_network,
        )

    def __repr__(self) -> str:
        return f"{self.node_id}"
