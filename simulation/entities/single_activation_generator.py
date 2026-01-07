from __future__ import annotations
import numpy
from pydantic import BaseModel, Field

from simulation.gen_infrastructure.activation import ActivationMetadata, EntityID
from simulation.random_generator import FloatGenerator


class SpecificActivationProfile(BaseModel):
    average_runtime: float = Field(default=0.2)
    runtime_variance: float = Field(default=0.7)


class GeneralActivationsSettings(BaseModel):
    external_activation_pool_size: int = Field(default=1)
    same_activation_variance: float = Field(
        default=0.4,
        ge=0.0,
        description="Variance of the processing time of the same activation in different clusters"
    )
    external_activation_time_random_seed: int = Field(
        default=0x12345678,
        description="Random seed for generating times at which external activations are sent"
    )

    @property
    def saturate_external_activations(self) -> bool:
        return self.external_activation_pool_size > 0


class UnlinkedActivationGenerator:
    ID_LENGTH = 60
    MAX_ID = (1 << ID_LENGTH)

    def __init__(
        self,
        entity_ids: list[EntityID],
        runtime_settings: SpecificActivationProfile,
        seed: int,
    ) -> None:
        self._processing_time_generator = FloatGenerator(
            desired_mean=runtime_settings.average_runtime,
            desired_deviation=runtime_settings.runtime_variance,
            seed=seed ^ 1,
        )
        self._entity_ids = entity_ids
        self._runtime_settings = runtime_settings
        self._random_generator = numpy.random.default_rng(seed)

    def next(self) -> ActivationMetadata:
        return ActivationMetadata(
            activation_id=self._random_generator.integers(
                low=0,
                high=self.MAX_ID,
            ),
            avg_processing_time=self._processing_time_generator.next(),
            entity_id=self._random_generator.choice(self._entity_ids)
        )
