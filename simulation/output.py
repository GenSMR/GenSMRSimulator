from __future__ import annotations
from collections import defaultdict
from pydantic import Field
from typing import TYPE_CHECKING, Any, Callable, Iterator

from simulation.gen_infrastructure.activation import ActivationsOutput
from simulation.partial_output import GradualOutput
from simulation.versioned_objects import MigrationRegistry, SchemaVersion, VersionedModel
from simulation.infrastructure.networks.continent_latency_manager import Location
from simulation.infrastructure.networks.networks import NetworkOutput
from simulation.gen_infrastructure.processing_unit import ShardID, ValidatorID
from simulation.gen_infrastructure.consensus_node import ConsensusOutput, SequenceNumber
from simulation.gen_infrastructure.execution.execution import ExecutionOutput

if TYPE_CHECKING:
    from simulation.simulation_manager import SimulationManager


class LeaderIDOutput(GradualOutput[SequenceNumber, ValidatorID]):
    @property
    def ids(self) -> dict[SequenceNumber, ValidatorID]:
        return self.data

    def _get_savable_criteria(self) -> Callable[[ValidatorID, Any], bool]:
        return lambda validator_id, simulation_manager: True


class Output(VersionedModel):
    @classmethod
    def get_current_version(cls) -> SchemaVersion:
        """Get the current version for this model class"""
        return SchemaVersion.V1_4_0

    @classmethod
    def get_migration_registry(cls) -> MigrationRegistry:
        """Get the migration registry for this model class"""
        return output_migration_registry

    shard_ids: list[ShardID] = Field(default_factory=list)
    cluster_ids: list[ValidatorID] = Field(default_factory=list)

    consensus: dict[ValidatorID, ConsensusOutput] = Field(default_factory=dict)
    execution: dict[ValidatorID, dict[ShardID, ExecutionOutput]] = Field(default_factory=dict)

    activations: ActivationsOutput = Field(default_factory=ActivationsOutput)

    validator_network: NetworkOutput = Field(default_factory=NetworkOutput)
    cluster_networks: dict[ValidatorID, NetworkOutput] = Field(default_factory=lambda: defaultdict(NetworkOutput))
    cluster_locations: dict[ValidatorID, Location] = Field(default_factory=dict)

    leader_id: LeaderIDOutput = Field(default_factory=LeaderIDOutput)

    def follower_ids(self, block_number: SequenceNumber) -> Iterator[ValidatorID]:
        leader_id = self.leader_id.ids[block_number]
        for cluster_id in self.cluster_ids:
            if cluster_id != leader_id:
                yield cluster_id

    def arbitrary_shard_id(self) -> ShardID:
        return self.shard_ids[0]

    def arbitrary_cluster_id(self) -> ValidatorID:
        return self.cluster_ids[1]

    def get_partial_output(self, simulation_manager: SimulationManager) -> PartialOutput:
        new_output = PartialOutput(
            consensus={
                cluster_id: consensus_output.get_partial_data_to_save(simulation_manager)
                for cluster_id, consensus_output in self.consensus.items()
            },
            execution={
                cluster_id: {
                    shard_id: execution_output.get_partial_data_to_save(simulation_manager)
                    for shard_id, execution_output in shard_dict.items()
                }
                for cluster_id, shard_dict in self.execution.items()
            },
            leader_id=self.leader_id.get_partial_data_to_save(simulation_manager)
        )
        return new_output

    def merge_partial_output(self, partial_output: PartialOutput) -> None:
        for cluster_id, consensus_partial in partial_output.consensus.items():
            self.consensus[cluster_id].merge_partial_data(consensus_partial)
        for cluster_id, shard_dict in partial_output.execution.items():
            for shard_id, execution_partial in shard_dict.items():
                self.execution[cluster_id][shard_id].merge_partial_data(execution_partial)
        self.leader_id.merge_partial_data(partial_output.leader_id)


class PartialOutput(VersionedModel):
    consensus: dict[ValidatorID, ConsensusOutput] = Field(default_factory=dict)
    execution: dict[ValidatorID, dict[ShardID, ExecutionOutput]] = Field(default_factory=dict)
    leader_id: LeaderIDOutput = Field(default_factory=LeaderIDOutput)

    @classmethod
    def get_current_version(cls) -> SchemaVersion:
        """Get the current version for this model class"""
        return SchemaVersion.V1_3_0

    @classmethod
    def get_migration_registry(cls) -> MigrationRegistry:
        """Get the migration registry for this model class"""
        return output_migration_registry


output_migration_registry = MigrationRegistry()


@Output.migration_method(SchemaVersion.NO_VERSION, SchemaVersion.V1_0_0)
def migrate_output_NoVersion_to_V1_0_0(data: dict[str, Any]) -> None:
    pass


@Output.migration_method(SchemaVersion.V1_0_0, SchemaVersion.V1_1_0)
def migrate_output_V1_0_0_to_V1_1_0(data: dict[str, Any]) -> None:
    def update_node_output(node_data: dict[str, Any]) -> None:
        node_data.pop('processed_payloads', None)
        node_data.pop('leftover_payloads', None)

    if 'execution' in data:
        assert type(data['execution']) is dict
        for cluster_data in data['execution'].values():
            assert type(cluster_data) is dict
            for shard_data in cluster_data.values():
                update_node_output(shard_data)

    if 'consensus' in data:
        assert type(data['consensus']) is dict
        for consensus_node_value in data['consensus'].values():
            update_node_output(consensus_node_value)


@Output.migration_method(SchemaVersion.V1_1_0, SchemaVersion.V1_2_0)
def migrate_output_V1_1_0_to_V1_2_0(data: dict[str, Any]) -> None:
    if 'consensus' not in data:
        return
    assert type(data['consensus']) is dict
    for consensus_node_value in data['consensus'].values():
        assert type(consensus_node_value) is dict
        consensus_node_value.pop('leader_index', None)


@Output.migration_method(SchemaVersion.V1_2_0, SchemaVersion.V1_3_0)
def migrate_output_V1_2_0_to_V1_3_0(data: dict[str, Any]) -> None:
    if 'activations' not in data:
        return
    assert type(data['activations']) is dict
    data['activations']['finality_timeline'] = {
        'WINDOW_SIZE': 1.0,
        'total_finalities': {},
        'activations_aggregated': {}
    }


@Output.migration_method(SchemaVersion.V1_3_0, SchemaVersion.V1_4_0)
def migrate_output_V1_3_0_to_V1_4_0(data: dict[str, Any]) -> None:
    leader_ids = data.get('leader_id')
    assert type(leader_ids) is dict
    if 'data' in leader_ids:
        assert len(leader_ids) == 1
        return
    data['leader_id'] = {
        'data': leader_ids,
    }

    for consensus in data.get('consensus').values():
        consensus['data'] = consensus.pop('blocks', {})
    for cluster_execution in data.get('execution').values():
        for execution in cluster_execution.values():
            execution['data'] = execution.pop('blocks', {})

    if 'activations' in data:
        activations = data['activations']
        assert type(activations) is dict
        activations.pop('finality_timeline', None)
