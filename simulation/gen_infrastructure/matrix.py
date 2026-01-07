from __future__ import annotations
from typing import TYPE_CHECKING, Iterator

import numpy

from simulation.gen_infrastructure.activation import Activation, EntityID
from simulation.gen_infrastructure.consensus_node import SequenceNumber
from simulation.gen_infrastructure.cluster import Cluster
from simulation.gen_infrastructure.consensus_node import ConsensusNode
from simulation.infrastructure.networks.continent_latency_manager import Continent
from simulation.gen_infrastructure.processing_unit import ProcessingUnit, MatrixID, ShardID, ValidatorID


if TYPE_CHECKING:
    from simulation.simulation_manager import SimulationManager


class Matrix:
    def __init__(self, simulation_manager: SimulationManager):
        self.simulation_manager = simulation_manager

        shard_id_random_generator = numpy.random.default_rng(
            self.simulation_manager.settings.shard_id_seed ^ self.simulation_manager.settings.global_random_seed
        )
        self.cluster_ids: list[ValidatorID] = list(range(self.simulation_manager.settings.n_clusters))
        self.shard_ids: list[ShardID] = shard_id_random_generator.integers(
            ConsensusNode.SHARD_ID + 1,
            2**31 - 1,
            size=simulation_manager.settings.n_shards
        ).tolist()
        assert len(self.cluster_ids) == len(set(self.cluster_ids)), "Cluster IDs must be unique"
        assert len(self.shard_ids) == len(set(self.shard_ids)), "Shard IDs must be unique"
        self.current_leader_index: int = 0
        self.leader_history: dict[SequenceNumber, ValidatorID] = {}

        assert sum(simulation_manager.settings.locations.continents.values()) <= simulation_manager.settings.n_clusters
        cluster_continents: list[Continent] = sum(
            [[continent] * count for continent, count in simulation_manager.settings.locations.continents.items()], [])
        while len(cluster_continents) < simulation_manager.settings.n_clusters:
            for continent in Continent:
                if len(cluster_continents) == simulation_manager.settings.n_clusters:
                    break
                cluster_continents.append(continent)
        self.simulation_manager.random_location_generator.shuffle(cluster_continents)

        self.clusters: dict[ValidatorID, Cluster] = {
            cluster_id: Cluster(cluster_id=cluster_id,
                                continent=continent,
                                shard_ids=self.shard_ids,
                                simulation_manager=simulation_manager)
            for continent, cluster_id in zip(cluster_continents, self.cluster_ids)}

        self.distances: dict[ValidatorID, dict[ValidatorID, float]] = {
            cluster1.cluster_id:
                {cluster2.cluster_id: cluster1.calculate_distance(cluster2)
                 for cluster2 in self.clusters.values()}
            for cluster1 in self.clusters.values()}

        self.entities_to_shard_id: dict[EntityID, ShardID] = {}

        self.simulation_manager.output.cluster_ids = self.cluster_ids
        self.simulation_manager.output.shard_ids = self.shard_ids
        self._initialize_all_message_dispatchers()

    def _initialize_all_message_dispatchers(self) -> None:
        shards: dict[ShardID, dict[ValidatorID, MatrixID]] = {
            shard_id: {
                cluster_id: cluster.get_node(shard_id).node_id
                for cluster_id, cluster in self.clusters.items()}
            for shard_id in self.shard_ids + [ConsensusNode.SHARD_ID]
        }
        cluster_ids: dict[ValidatorID, dict[ShardID, MatrixID]] = {
            cluster_id: {
                shard_id: cluster.get_node(shard_id).node_id
                for shard_id in self.shard_ids + [ConsensusNode.SHARD_ID]}
            for cluster_id, cluster in self.clusters.items()
        }

        for node in self.get_all_nodes():
            node._message_dispatcher_shard.initialize_destinations(shards[node.node_id.shard_id])
            node._message_dispatcher_intra_cluster.initialize_destinations(cluster_ids[node.node_id.cluster_id])

    def map_entities_to_shards(self, entity_ids: list[list[EntityID]]) -> None:
        assert len(entity_ids) == len(self.shard_ids)
        for shard_id, ids in zip(self.shard_ids, entity_ids):
            for entity_id in ids:
                assert entity_id not in self.entities_to_shard_id, f"Entity ID {entity_id} is already mapped to a shard"
                self.entities_to_shard_id[entity_id] = shard_id

            for cluster in self.clusters.values():
                node = cluster.execution_nodes[shard_id]
                node.assign_entities(ids)

    def receive_external_activation(self, activation: Activation):
        shard_id = self.entities_to_shard_id[activation.activation_tree.entity_id]
        node = self.get_current_leader_cluster().get_node(shard_id)
        node.receive_payload(activation)

    def get_all_nodes(self) -> Iterator[ProcessingUnit]:
        for cluster in self.clusters.values():
            yield from cluster.get_nodes()

    def get_representatives(self) -> dict[ValidatorID, ConsensusNode]:
        return {cluster_id: cluster.consensus_node for cluster_id, cluster in self.clusters.items()}

    def get_current_leader_id(self) -> ValidatorID:
        return self.cluster_ids[self.current_leader_index]

    def get_current_leader_cluster(self) -> Cluster:
        return self.clusters[self.get_current_leader_id()]

    def get_leader_at_block(self, block_number: SequenceNumber) -> ValidatorID:
        return self.leader_history[block_number]

    def get_leader_cluster_at_block(self, block_number: SequenceNumber) -> Cluster:
        return self.clusters[self.get_leader_at_block(block_number)]

    def get_follower_clusters(self, block_number: SequenceNumber) -> Iterator[Cluster]:
        leader_cluster_id = self.get_leader_at_block(block_number)
        for cluster_id, cluster in self.clusters.items():
            if cluster_id != leader_cluster_id:
                yield cluster

    def get_cluster(self, cluster_id: ValidatorID) -> Cluster:
        return self.clusters[cluster_id]

    def get_node(self, index: MatrixID) -> ProcessingUnit:
        return self.clusters[index.cluster_id].get_node(index.shard_id)

    def set_execution_node(self, index: MatrixID, value: ProcessingUnit) -> None:
        self.clusters[index.cluster_id].set_node(index.shard_id, value)

    def get_last_finalized_block(self) -> SequenceNumber:
        return self.get_current_leader_cluster().consensus_node._next_block_number_to_finalize
