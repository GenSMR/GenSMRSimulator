from __future__ import annotations
from enum import Enum
import json
import os
from typing import Dict

import numpy
from pydantic import BaseModel, Field


class Continent(str, Enum):
    ASIA = "Asia"
    NORTH_AMERICA = "North America"
    SOUTH_AMERICA = "South America"
    AFRICA = "Africa"
    EUROPE = "Europe"
    AUSTRALIA = "Australia"


CONTINENT_BOUNDARIES: Dict[Continent, tuple[tuple[float, float], tuple[float, float]]] = {
    Continent.ASIA: ((60.0, 150.0), (10.0, 60.0)),  # Asia boundaries
    Continent.NORTH_AMERICA: ((-170.0, -50.0), (15.0, 70.0)),  # North America boundaries
    Continent.SOUTH_AMERICA: ((-85.0, -30.0), (-60.0, 15.0)),  # South America boundaries
    Continent.AFRICA: ((-20.0, 55.0), (-35.0, 35.0)),  # Africa boundaries
    Continent.EUROPE: ((-25.0, 45.0), (35.0, 70.0)),  # Europe boundaries
    Continent.AUSTRALIA: ((110.0, 155.0), (-45.0, -10.0)),  # Australia boundaries
}


class LocationSettings(BaseModel):
    random_seed: int = Field(
        default=0xDEADBEEF,
        description="Random seed for location generation"
    )
    continents: dict[Continent, int] = Field(
        default_factory=lambda: {},
        description="Location of each cluster by cluster ID (Asia, North America, South America, Africa, Europe, Australia)",
    )


class Location(BaseModel):
    longitude: float
    latitude: float
    continent: Continent

    def __repr__(self) -> str:
        return f"at ({self.longitude}, {self.latitude}) in {self.continent}"

    def calculate_distance(self, other: Location) -> float:
        if self == other:
            return 0
        return (((self.longitude - other.longitude) ** 2 + (self.latitude - other.latitude) ** 2) / 2) ** 0.5

    @classmethod
    def _generate_location_in_continent(cls, continent: Continent, random_generator: numpy.random.Generator) -> Location:
        (min_lon, max_lon), (min_lat, max_lat) = CONTINENT_BOUNDARIES[continent]
        return Location(longitude=random_generator.uniform(low=min_lon, high=max_lon),
                        latitude=random_generator.uniform(low=min_lat, high=max_lat),
                        continent=continent)


class InternetLatencyModel(BaseModel):
    baseline_ms: float = Field(default=15.0, description="Base propagation + serialization delay")
    jitter_mean_ms: float = Field(default=1.5, description="Mean of lognormal jitter (small multiplicative)")
    jitter_sd_ms: float = Field(default=0.7, description="Standard deviation of lognormal jitter")
    tail_prob: float = Field(default=0.006, description="Probability of heavy-tail events")
    tail_scale_ms: float = Field(default=10.0, description="Scale parameter for Pareto tail")
    tail_alpha: float = Field(default=1.8, description="Shape parameter for Pareto tail (lower = heavier)")

    def sample_latency(self, random_generator: numpy.random.Generator) -> float:
        latency = self.baseline_ms

        # Add lognormal jitter (small multiplicative)
        jitter = random_generator.lognormal(
            mean=numpy.log(self.jitter_mean_ms),
            sigma=self.jitter_sd_ms
        )
        latency += jitter

        if random_generator.random() < self.tail_prob:
            # Pareto distribution for heavy-tail events
            while True:
                tail_delay = self.tail_scale_ms * (random_generator.pareto(self.tail_alpha) + 1)
                if tail_delay < self.baseline_ms:   # cap the tail delay to avoid extreme values
                    break
            latency += tail_delay

        return max(0.1, latency)  # Ensure positive latency


class ContinentLatencySettings(BaseModel):
    continent_latencies: Dict[Continent, Dict[Continent, InternetLatencyModel]] = Field(
        default_factory=dict,
        description="Latency parameters between continents",
    )


class ContinentLatencyManager:
    def __init__(self, config_file_path: str = "config/continent_latency_config.json"):
        if not os.path.exists(config_file_path):
            raise FileNotFoundError(f"Latency config file not found: {config_file_path}")
        with open(config_file_path, 'r') as f:
            data = json.load(f)
            data = json.dumps(data)
        self.settings = ContinentLatencySettings.model_validate_json(json_data=data)

    def get_base_latency_ms(
        self,
        source_continent: Continent,
        dest_continent: Continent
    ) -> float:
        assert source_continent in self.settings.continent_latencies
        assert dest_continent in self.settings.continent_latencies[source_continent]

        model = self.settings.continent_latencies[source_continent][dest_continent]
        return model.baseline_ms

    def generate_latency(
        self,
        source_continent: Continent,
        dest_continent: Continent,
        random_generator: numpy.random.Generator
    ) -> float:
        assert source_continent in self.settings.continent_latencies
        assert dest_continent in self.settings.continent_latencies[source_continent]

        model = self.settings.continent_latencies[source_continent][dest_continent]
        return model.sample_latency(random_generator)
