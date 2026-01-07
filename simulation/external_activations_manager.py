from __future__ import annotations
from typing import TYPE_CHECKING

import numpy
from simulation.entities.all_entities_manager import EntitiesManager
from simulation.gen_infrastructure.activation import ActivationMetadata, EntityID, ExternalActivation

if TYPE_CHECKING:
    from simulation.simulation_manager import SimulationManager


class ExternalActivationsManager:
    def __init__(self, entities_manager: EntitiesManager, simulation_manager: SimulationManager) -> None:
        self.entities_manager = entities_manager
        self.simulation_manager = simulation_manager

        self._time_interval_generators: dict[EntityID, numpy.random.Generator] = {}
        self._time_intervals: dict[EntityID, float] = {}

    def initialize_external_activation_flow(self) -> None:
        assert not self.simulation_manager.settings.activations.saturate_external_activations

        seed = \
            self.simulation_manager.settings.activations.external_activation_time_random_seed ^ \
            self.simulation_manager.settings.global_random_seed

        for entity_id in self.entities_manager.all_entity_ids:
            if not self.entities_manager.is_eligible_for_external_activation(entity_id):
                continue
            self._time_interval_generators[entity_id] = numpy.random.default_rng(seed ^ entity_id)
            self._time_intervals[entity_id] = self.entities_manager.expected_entity_runtime_per_second(entity_id)
            self.simulation_manager.scheduler.schedule_now(self._send_external_activations_loop)(entity_id)

    def create_external_activation(self, activation_metadata: ActivationMetadata) -> ExternalActivation:
        return ExternalActivation.create_from_metadata(activation_metadata)

    def _send_external_activations_loop(self, entity_id: EntityID) -> None:
        self.send_external_activation(self.entities_manager.generate_transaction(entity_id))

        if self.simulation_manager.matrix.get_current_leader_cluster().consensus_node._next_expected_block_number >= \
           self.simulation_manager.settings.n_ticks:
            return

        self.simulation_manager.scheduler.schedule_later(
            self._send_external_activations_loop,
            # delay=self._time_interval_generators[entity_id].exponential(self._time_intervals[entity_id])
            delay=self._time_intervals[entity_id]
        )(
            entity_id
        )

    def send_external_activation(self, activation: ActivationMetadata) -> None:
        external_activation = self.create_external_activation(activation_metadata=activation)

        shard_id = self.simulation_manager.matrix.entities_to_shard_id[activation.entity_id]
        destination = self.simulation_manager.matrix.get_current_leader_cluster().get_node(shard_id)

        self.simulation_manager.scheduler.schedule_now(destination.receive_payload)(external_activation)
