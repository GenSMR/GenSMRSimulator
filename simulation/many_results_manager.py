from copy import deepcopy
from typing import Self
from pydantic import BaseModel, model_validator
from simulation.results import ResultsManager


class ManyResultsManager(BaseModel):
    results: list[ResultsManager]

    @model_validator(mode='after')
    def all_settings_equal(self) -> Self:
        if not self.results:
            raise ValueError("Must contain at least one simulation result")

        first_settings = self.results[0].settings
        for result in self.results[1:]:
            current_settings = deepcopy(result.settings)

            current_settings.global_random_seed = first_settings.global_random_seed
            current_settings.shard_id_seed = first_settings.shard_id_seed
            current_settings.execution.random_seed = first_settings.execution.random_seed
            current_settings.locations.random_seed = first_settings.locations.random_seed
            current_settings.entities.entity_ids_seed = first_settings.entities.entity_ids_seed
            current_settings.validator_network.random_seed = first_settings.validator_network.random_seed
            current_settings.intra_cluster_network.random_seed = first_settings.intra_cluster_network.random_seed

            if not current_settings == first_settings:
                raise ValueError("All simulation results must have the same settings except for random seeds")
        return self
