from __future__ import annotations
from abc import abstractmethod, ABC
import asyncio
from collections import defaultdict
import gc
from typing import Callable, Optional, Self
from pydantic import BaseModel, Field

from simulation.gen_infrastructure.consensus_node import ConsensusNode, SequenceNumber
from simulation.gen_infrastructure.execution.execution import BlockExecutionOutput
from simulation.gen_infrastructure.processing_unit import ShardID, ValidatorID
from simulation.infrastructure.networks.networks import NetworkOutput
from simulation.output import Output, PartialOutput
from simulation.settings import SECOND, Settings


class ResultsManager(BaseModel, ABC):
    settings: Settings
    output: Output

    def is_fully_loaded(self) -> bool:
        return True

    def get_leader_follower_diff_times(self, block_number: SequenceNumber) -> dict[ValidatorID, float]:
        leader_id = self.output.leader_id.ids[block_number]
        return {
            follower_id: (self.output.consensus[follower_id].blocks[block_number].start_consensus -
                          self.output.consensus[leader_id].blocks[block_number].start_consensus)
            for follower_id in self.output.follower_ids(block_number)
        }

    def _leader_consensus_end_time(self, block_number: int) -> float:
        leader_id = self.output.leader_id.ids[block_number]
        return self.output.consensus[leader_id].blocks[block_number].end_consensus

    def leader_finalization_time(self, block_number: SequenceNumber) -> float:
        return self.output.consensus[self.output.leader_id.ids[block_number]].blocks[block_number].finalization_time

    def total_activations(self) -> int:
        return sum(
            self.total_activations_in_block(block_number)
            for block_number in range(self.settings.n_ticks)
        )

    def tps(self) -> float:
        first_finalization_time = self._leader_consensus_end_time(0)
        last_finalization_time = self._leader_consensus_end_time(self.settings.n_ticks - 1)

        activations_without_genesis = self.total_activations() - self.total_activations_in_block(0)
        time_interval = last_finalization_time - first_finalization_time
        assert time_interval > 0, "Time interval for throughput calculation must be positive."
        return SECOND * activations_without_genesis / time_interval

    @abstractmethod
    def leader_execution_time(self, shard_id: ShardID, block_number: SequenceNumber) -> float:
        raise NotImplementedError("Use ResultsManager for final results analysis.")

    @abstractmethod
    def execution_matrix_at_block(self, block_number: SequenceNumber) -> dict[ValidatorID, dict[ShardID, BlockExecutionOutput]]:
        raise NotImplementedError("Use ResultsManager for final results analysis.")

    @abstractmethod
    def total_activations_in_block(self, block_index: SequenceNumber) -> int:
        raise NotImplementedError("Use ResultsManager for final results analysis.")

    @abstractmethod
    def followers_execution_times(self, shard_id: ShardID) -> dict[SequenceNumber, list[float]]:
        raise NotImplementedError("Use ResultsManager for final results analysis.")


class DynamicResults(ResultsManager):
    partial_outputs_loader: PartialOutputLoader

    total_activations_in_block_field: dict[SequenceNumber, int] = Field(default_factory=lambda: defaultdict(int))

    current_shard_id: Optional[ShardID] = Field(default=None)
    execution_times_at_shard: dict[ValidatorID, dict[SequenceNumber, float]] = Field(default_factory=dict)

    current_block_number: Optional[SequenceNumber] = Field(default=None)
    execution_matrix_at_block_field: dict[ValidatorID, dict[ShardID, float]] = Field(default_factory=dict)

    model_config = {
        "arbitrary_types_allowed": True,
    }

    def model_post_init(self, context):
        super().model_post_init(context)
        self.reset_before_sync(
            shard_id=self.output.arbitrary_shard_id(),
            block_number=0
        )

    def sync_to_shard_id_and_block_number(self, shard_id: ShardID, block_number: SequenceNumber) -> None:
        if shard_id == self.current_shard_id and block_number == self.current_block_number:
            return
        self.reset_before_sync(
            shard_id=shard_id,
            block_number=block_number
        )
        asyncio.run(
            self.partial_outputs_loader.process_all_partial_outputs(
                dynamic_results=self,
                calculation=DynamicResults.update_execution_from_partial_output
            )
        )

    def initial_update_from_partial_output(self, partial_output: PartialOutput) -> None:
        arbitrary_cluster_id = self.output.arbitrary_cluster_id()

        self.output.leader_id.ids.update(partial_output.leader_id.ids)

        for validator_id in self.output.cluster_ids:
            self.output.consensus[validator_id].blocks.update(partial_output.consensus[validator_id].blocks)

        for exec_output in partial_output.execution[arbitrary_cluster_id].values():
            for block_number, block_output in exec_output.blocks.items():
                self.total_activations_in_block_field[block_number] += block_output.total_activations

        self.update_execution_from_partial_output(partial_output)

    def reset_before_sync(self, shard_id: ShardID, block_number: SequenceNumber) -> None:
        if shard_id == self.current_shard_id and block_number == self.current_block_number:
            return
        self.current_shard_id = shard_id
        self.current_block_number = block_number
        self.execution_times_at_shard.clear()
        for validator_id in self.output.cluster_ids:
            self.execution_times_at_shard[validator_id] = {}

        self.execution_matrix_at_block_field = {
            cluster_id: {
                shard_id: None
                for shard_id in self.output.shard_ids
            }
            for cluster_id in self.output.cluster_ids
        }

    def update_execution_from_partial_output(self, partial_output: PartialOutput) -> None:
        for cluster_id, cluster_execution in partial_output.execution.items():
            shard_execution = cluster_execution[self.current_shard_id]
            for block_number, block_output in shard_execution.blocks.items():
                assert block_number not in self.execution_times_at_shard[cluster_id]
                self.execution_times_at_shard[cluster_id][block_number] = block_output.total_time

        for cluster_id, cluster_execution in partial_output.execution.items():
            for shard_id, shard_execution in cluster_execution.items():
                if self.current_block_number in shard_execution.blocks:
                    self.execution_matrix_at_block_field[cluster_id][shard_id] = shard_execution.blocks[self.current_block_number]

    def total_activations_in_block(self, block_index: SequenceNumber) -> int:
        return self.total_activations_in_block_field[block_index]

    def leader_execution_time(self, shard_id: ShardID, block_number: SequenceNumber) -> float:
        if shard_id != self.current_shard_id or block_number != self.current_block_number:
            raise ValueError("Leader execution time requested for shard/block not currently loaded.")

        leader_id = self.output.leader_id.ids[block_number]
        return self.execution_times_at_shard[leader_id][block_number]

    def followers_execution_times(self, shard_id: ShardID) -> dict[SequenceNumber, list[float]]:
        if shard_id != self.current_shard_id:
            raise ValueError("Leader execution time requested for shard/block not currently loaded.")

        return {
            block_number: [
                self.execution_times_at_shard[cluster_id][block_number]
                for cluster_id in self.output.follower_ids(block_number)
            ]
            for block_number in range(self.settings.n_ticks)
        }

    def execution_matrix_at_block(self, block_number: SequenceNumber) -> dict[ValidatorID, dict[ShardID, BlockExecutionOutput]]:
        if block_number != self.current_block_number:
            raise ValueError("Leader execution time requested for shard/block not currently loaded.")

        return self.execution_matrix_at_block_field


class FullResults(ResultsManager):
    def _dict_keys_match_n_ticks(self, d: dict) -> bool:
        return set(d.keys()) == set(range(self.settings.n_ticks))

    def _dict_keys_match_shard_ids(self, d: dict) -> bool:
        return set(d.keys()) == set(self.output.shard_ids)

    def _dict_keys_match_cluster_ids(self, d: dict) -> bool:
        return set(d.keys()) == set(self.output.cluster_ids)

    def _validate_network_integrity(self, network: NetworkOutput) -> None:
        if not (network.total_messages == sum(network.total_message_types.values())):
            raise ValueError("Total messages count does not match sum of message types.")
        for message_type, count in network.total_message_types.items():
            if count <= 0:
                raise ValueError(f"Non-positive message count for type {message_type}.")

    def assert_integrity(self) -> Self:
        # shard_ids
        if len(self.output.shard_ids) != len(set(self.output.shard_ids)):
            raise ValueError("Duplicate shard IDs found in output.")
        if len(self.output.shard_ids) != self.settings.n_shards:
            raise ValueError("Number of shard IDs in output does not match settings.")
        if ConsensusNode.SHARD_ID in self.output.shard_ids:
            raise ValueError("Consensus node shard ID found in execution shard IDs.")

        # cluster_ids
        if len(self.output.cluster_ids) != len(set(self.output.cluster_ids)):
            raise ValueError("Duplicate cluster IDs found in output.")
        if len(self.output.cluster_ids) != self.settings.n_clusters:
            raise ValueError("Number of cluster IDs in output does not match settings.")

        # leader_id
        if not self._dict_keys_match_n_ticks(self.output.leader_id.ids):
            raise ValueError("Leader IDs in output do not match the number of ticks.")
        for block_number, leader_id in self.output.leader_id.ids.items():
            if leader_id not in self.output.cluster_ids:
                raise ValueError(f"Leader ID {leader_id} at block {block_number} not found in cluster IDs.")

        # cluster_locations
        if not self._dict_keys_match_cluster_ids(self.output.cluster_locations):
            raise ValueError("Cluster locations in output do not match cluster IDs.")
        for cluster_id, location in self.output.cluster_locations.items():
            if not (-180 <= location.longitude <= 180):
                raise ValueError(f"Invalid longitude {location.longitude} for cluster ID {cluster_id}.")
            if not (-180 <= location.latitude <= 180):
                raise ValueError(f"Invalid latitude {location.latitude} for cluster ID {cluster_id}.")

        # validator_network
        self._validate_network_integrity(self.output.validator_network)

        # cluster_networks
        if not self._dict_keys_match_cluster_ids(self.output.cluster_networks):
            raise ValueError("Cluster networks in output do not match cluster IDs.")
        for cluster_networks in self.output.cluster_networks.values():
            self._validate_network_integrity(cluster_networks)

        # consensus
        if not self._dict_keys_match_cluster_ids(self.output.consensus):
            raise ValueError("Consensus networks in output do not match cluster IDs.")
        for cluster_id, consensus_output in self.output.consensus.items():
            if not self._dict_keys_match_n_ticks(consensus_output.blocks):
                raise ValueError(f"Blocks in consensus output for cluster {cluster_id} do not match number of ticks.")
            prv_start_time = 0
            prv_end_time = 0
            for block_number in range(self.settings.n_ticks):
                block_output = consensus_output.blocks[block_number]
                if block_output.start_consensus < prv_start_time:
                    raise ValueError(f"Block {block_number} start time {block_output.start_consensus} is before its predecessor start time {prv_start_time}.")    # noqa: E501
                if block_output.end_consensus < block_output.start_consensus:
                    raise ValueError(f"Block {block_number} end time {block_output.end_consensus} is before its start time {block_output.start_consensus}.")    # noqa: E501
                if block_output.end_consensus < prv_end_time:
                    raise ValueError(f"Block {block_number} end time {block_output.end_consensus} is before its predecessor end time {prv_end_time}.")    # noqa: E501
                if not block_output.finalized:
                    raise ValueError(f"Block {block_number} is not marked as finalized.")
                prv_start_time = block_output.start_consensus
                prv_end_time = block_output.end_consensus

        # execution
        if not self._dict_keys_match_cluster_ids(self.output.execution):
            raise ValueError("Execution networks in output do not match cluster IDs.")
        for cluster_id, cluster_execution in self.output.execution.items():
            if not self._dict_keys_match_shard_ids(cluster_execution):
                raise ValueError(f"Shards in cluster {cluster_id} execution do not match shard IDs.")
            for shard_id, shard_execution in cluster_execution.items():
                if not self._dict_keys_match_n_ticks(shard_execution.blocks):
                    raise ValueError(f"Blocks in shard {shard_id} execution do not match number of ticks.")
                prv_end_time = 0
                for block_number in range(self.settings.n_ticks):
                    block_output = shard_execution.blocks[block_number]
                    if block_output.begin_time < prv_end_time:
                        raise ValueError(f"Block {block_number} start time {block_output.begin_time} is before its predecessor end time {prv_end_time}.")    # noqa: E501
                    prv_end_time = block_output.end_time
                    if block_output.end_time < block_output.begin_time:
                        raise ValueError(f"Block {block_number} end time {block_output.end_time} is before its start time {block_output.begin_time}.")    # noqa: E501
                    # unfortunately, floating point precision issues may arise here
                    if block_output.processing_time > (block_output.end_time - block_output.begin_time) + 0.0001:
                        raise ValueError(f"Block {block_number} processing time {block_output.processing_time} exceeds total time {block_output.end_time - block_output.begin_time}.")    # noqa: E501
        return self

    def followers_execution_times(self, shard_id: ShardID) -> dict[SequenceNumber, list[float]]:
        return {
            block_number: [
                self.output.execution[cluster_id][shard_id].blocks[block_number].total_time
                for cluster_id in self.output.follower_ids(block_number)
            ]
            for block_number in range(self.settings.n_ticks)
        }

    def total_activations_in_block(self, block_index: SequenceNumber) -> int:
        execution_cluster = self.output.execution[self.output.arbitrary_cluster_id()]
        return sum(execution_cluster[shard_id].blocks[block_index].total_activations
                   for shard_id in self.output.shard_ids)

    def leader_execution_time(self, shard_id: ShardID, block_number: SequenceNumber) -> float:
        return self.output.execution[self.output.leader_id.ids[block_number]][shard_id].blocks[block_number].total_time

    def execution_matrix_at_block(self, block_number) -> dict[ValidatorID, dict[ShardID, BlockExecutionOutput]]:
        return {
            cluster_id: {
                shard_id: self.output.execution[cluster_id][shard_id].blocks[block_number]
                for shard_id in self.output.shard_ids
            }
            for cluster_id in self.output.cluster_ids
        }


class PartialOutputLoader(ABC):
    def __init__(
        self,
        all_partial_output_keys: list[str]
    ):
        self.unloaded_keys = set(all_partial_output_keys)
        self.loaded_keys = set()
        self.failed_keys = set()
        self._total_keys = len(all_partial_output_keys)

    def get_loading_tasks(
        self,
        dynamic_results: DynamicResults,
        calculation: Callable[[DynamicResults, PartialOutput], None],
        retry_failed: bool = False,
        semaphore: Optional[asyncio.Semaphore] = None
    ) -> list[asyncio.Task]:
        if retry_failed:
            self.unloaded_keys.update(self.failed_keys)
            self.failed_keys.clear()

        return [
            self.process_single_partial_output(
                dynamic_results=dynamic_results,
                calculation=calculation,
                key=key,
                semaphore=semaphore
            )
            for key in self.unloaded_keys
        ]

    async def process_all_partial_outputs(
        self,
        dynamic_results: DynamicResults,
        calculation: Callable[[DynamicResults, PartialOutput], None],
        max_parallel: int = 25
    ) -> None:
        """Process all partial outputs in parallel with a limit on concurrency."""
        semaphore = asyncio.Semaphore(max_parallel)

        await asyncio.gather(*self.get_loading_tasks(
            dynamic_results=dynamic_results,
            calculation=calculation,
            semaphore=semaphore
        ))

    async def process_single_partial_output(
        self,
        dynamic_results: DynamicResults,
        calculation: Callable[[DynamicResults, PartialOutput], None],
        key: str,
        semaphore: Optional[asyncio.Semaphore] = None
    ) -> None:
        if semaphore:
            async with semaphore:
                await self._process_single_partial_output_inner(
                    dynamic_results=dynamic_results,
                    calculation=calculation,
                    key=key
                )
        else:
            await self._process_single_partial_output_inner(
                dynamic_results=dynamic_results,
                calculation=calculation,
                key=key
            )

    async def _process_single_partial_output_inner(
        self,
        dynamic_results: DynamicResults,
        calculation: Callable[[DynamicResults, PartialOutput], None],
        key: str,
    ) -> None:
        assert key in self.unloaded_keys
        try:
            partial_output = await self._load_single_partial_output(key)
        except Exception as e:
            print(f"Error loading partial output for key {key}: {e}")
            self.failed_keys.add(key)
            self.unloaded_keys.remove(key)
            return
        self.loaded_keys.add(key)
        self.unloaded_keys.remove(key)
        print(f"Loaded {len(self.loaded_keys)}/{self._total_keys} parts from {key}", end='\r')
        calculation(dynamic_results, partial_output)
        del partial_output
        gc.collect()

    @abstractmethod
    async def _load_single_partial_output(
        self,
        key: str
    ) -> PartialOutput:
        ...
