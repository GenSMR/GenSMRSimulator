from __future__ import annotations
from collections import defaultdict
from collections.abc import Iterator
from copy import copy
from typing import TYPE_CHECKING

from simulation.gen_infrastructure.consensus_node import ConsensusNode, SequenceNumber
from simulation.gen_infrastructure.execution.execution import ExecutionNode

from simulation.gen_infrastructure.execution.payloads import UpdateMinBlockNumber
from simulation.infrastructure.networks.continent_latency_manager import Continent, Location
from simulation.gen_infrastructure.processing_unit import ProcessingUnit, MatrixID, ShardID, ValidatorID


if TYPE_CHECKING:
    from simulation.simulation_manager import SimulationManager


class Cluster:
    cluster_id: ValidatorID
    location: Location
    consensus_node: ConsensusNode
    execution_nodes: dict[ShardID, ExecutionNode]

    def __init__(self,
                 cluster_id: ValidatorID,
                 continent: Continent,
                 shard_ids: list[ShardID],
                 simulation_manager: SimulationManager):
        self.simulation_manager = simulation_manager
        self.cluster_id = cluster_id

        self.location = Location._generate_location_in_continent(
            continent,
            simulation_manager.random_location_generator
        )

        simulation_manager.output.cluster_locations[cluster_id] = self.location
        simulation_manager.output.execution[cluster_id] = {}

        intra_cluster_network_class = self.simulation_manager.settings.intra_cluster_network.network_class()
        self.intra_cluster_network = intra_cluster_network_class(
            settings=self.simulation_manager.settings.intra_cluster_network,
            output=simulation_manager.output.cluster_networks[cluster_id],
            simulation_manager=simulation_manager,
            seed=self.cluster_id
        )

        self.consensus_node = self.simulation_manager.consensus_class(
            node_id=MatrixID(
                shard_id=ConsensusNode.SHARD_ID,
                cluster_id=self.cluster_id
            ),
            cluster=self,
            simulation_manager=simulation_manager
        )
        self.execution_nodes: dict[ShardID, ExecutionNode] = {
            shard_id: ExecutionNode(
                    node_id=MatrixID(
                        shard_id=shard_id,
                        cluster_id=self.cluster_id
                    ),
                    cluster=self,
                    simulation_manager=simulation_manager
                )
            for shard_id in shard_ids
        }
        for node in self.get_nodes():
            self.intra_cluster_network.register_endpoint(
                node_id=node.node_id,
                node=node,
            )

        self._current_block_number_per_shard: dict[SequenceNumber, set[ShardID]] = defaultdict(set)
        self._current_block_number_per_shard[0] = set(shard_ids)
        self.earliest_block_number = 0

    @property
    def is_leader(self) -> bool:
        return self.consensus_node.is_leader()

    def calculate_distance(self, other: Cluster) -> float:
        return self.location.calculate_distance(other.location)

    def get_nodes(self) -> Iterator[ProcessingUnit]:
        yield self.consensus_node
        yield from self.execution_nodes.values()

    def get_node(self, shard_id: ShardID) -> ProcessingUnit:
        if shard_id == self.consensus_node.node_id.shard_id:
            return self.consensus_node
        return self.execution_nodes[shard_id]

    def set_node(self, index: ShardID, value: ProcessingUnit) -> None:
        if index == self.consensus_node.node_id.shard_id:
            raise ValueError("Cannot set consensus node.")
        assert index in self.execution_nodes, f"Invalid shard ID: {index}"
        self.execution_nodes[index] = value

    def set_role(self, is_leader: bool) -> None:
        execution_class = self.simulation_manager.leader_execution_class \
            if is_leader else self.simulation_manager.follower_execution_class
        for exec_node in self.execution_nodes.values():
            exec_node.switch_to_class(execution_class)

    def update_block_number(self, shard_id: ShardID, new_block_number: SequenceNumber) -> None:
        assert new_block_number > 0, "Block number must be positive."
        self._current_block_number_per_shard[new_block_number - 1].remove(shard_id)
        self._current_block_number_per_shard[new_block_number].add(shard_id)
        if self._current_block_number_per_shard[new_block_number - 1]:
            return
        del self._current_block_number_per_shard[new_block_number - 1]
        self.earliest_block_number = min(self._current_block_number_per_shard.keys())
        if self.earliest_block_number < new_block_number:
            return
        payload = UpdateMinBlockNumber(new_block_number=self.earliest_block_number)
        for exec_node in self.execution_nodes.values():
            self.simulation_manager.scheduler.schedule_now(exec_node.receive_payload)(copy(payload))
