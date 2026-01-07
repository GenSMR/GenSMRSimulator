from __future__ import annotations
from typing import TYPE_CHECKING


if TYPE_CHECKING:
    from simulation.simulation_manager import SimulationManager


class LeaderPicker:
    def __init__(self, simulation_manager: SimulationManager) -> None:
        self.simulation_manager = simulation_manager
        self.current_leader_index = 0
        self.next_view_block_number = self.simulation_manager.settings.consensus.blocks_in_view

    def next_leader(self) -> None:
        self.current_leader_index = (self.current_leader_index + 1) % self.simulation_manager.settings.n_clusters
        self.next_view_block_number += self.simulation_manager.settings.consensus.blocks_in_view

    def is_block_number_in_view(self, block_number: int) -> bool:
        if self.simulation_manager.settings.consensus.blocks_in_view == 0:
            return True
        return block_number < self.next_view_block_number
