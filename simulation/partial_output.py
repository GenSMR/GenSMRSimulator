from __future__ import annotations
from abc import ABC, abstractmethod
from collections.abc import Callable
from typing import TYPE_CHECKING, Generic, Self, TypeVar
from pydantic import BaseModel, Field

if TYPE_CHECKING:
    from simulation.simulation_manager import SimulationManager


KEY_TYPE = TypeVar('KEY_TYPE')
VALUE_TYPE = TypeVar('VALUE_TYPE', bound=BaseModel)


class GradualOutput(BaseModel, Generic[KEY_TYPE, VALUE_TYPE], ABC):
    data: dict[KEY_TYPE, VALUE_TYPE] = Field(default_factory=dict)

    @abstractmethod
    def _get_savable_criteria(self) -> Callable[[VALUE_TYPE, SimulationManager], bool]:
        """Get the criteria function to determine which data to save"""

    def get_partial_data_to_save(self, simulation_manager: SimulationManager) -> Self:
        """Save partial data for a specific key"""
        criteria = self._get_savable_criteria()
        keys = [key for key, item in self.data.items() if criteria(item, simulation_manager)]
        new_dict = {key: self.data.pop(key) for key in keys}
        return self.__class__(data=new_dict)

    def merge_partial_data(self, partial_output: Self) -> None:
        """Merge partial data from another PartialOutput instance"""
        for key in partial_output.data:
            if key in self.data:
                raise ValueError(f"Key {key} already exists in the data. Cannot merge.")

        self.data.update(partial_output.data)
