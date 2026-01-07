from typing import Literal
import numpy
from pydantic import Field, computed_field
from simulation.infrastructure.networks.networks import Network
from simulation.infrastructure.networks.random_latency import RandomGeneratorLatencySettings, RandomLatencyNetwork


class LogNormalLatencySettings(RandomGeneratorLatencySettings):
    random_type: Literal["log_normal"] = "log_normal"

    average_latency: float = Field(
        default=100.0,
        gt=0.0,
        description="Average latency for the network"
    )
    variance_multiplier: float = Field(
        default=0.2,
        ge=0.0,
        description="Variance multiplier to calculate variance from average latency",
    )

    @property
    def variance(self) -> float:
        return self.average_latency * self.variance_multiplier

    @classmethod
    def network_class(cls) -> type[Network]:
        return LogNormalLatencyNetwork

    model_config = {
        "discriminator": "random_type"
    }


class LogNormalLatencyNetwork(RandomLatencyNetwork):
    @property
    def config(self) -> LogNormalLatencySettings:
        return self._settings

    @computed_field
    def _mu(self) -> float:
        return numpy.log(self.config.average_latency**2 / numpy.sqrt(self.config.variance + self.config.average_latency**2))

    @computed_field
    def _sigma(self) -> float:
        return numpy.sqrt(numpy.log(1 + (self.config.variance / self.config.average_latency**2)))

    def _generate_random_latency(self, message) -> float:
        random_generator = self._get_random_generator(message)
        return random_generator.lognormal(mean=self._mu, sigma=self._sigma)
