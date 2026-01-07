from __future__ import annotations
from typing import TYPE_CHECKING, ClassVar, Literal

from pydantic import Field
from simulation.infrastructure.networks.continent_latency_manager import ContinentLatencyManager
from simulation.infrastructure.message import Message
from simulation.infrastructure.networks.networks import Network, NetworkOutput
from simulation.infrastructure.networks.random_latency import RandomGeneratorLatencySettings, RandomLatencyNetwork

if TYPE_CHECKING:
    from simulation.simulation_manager import SimulationManager


class ContinentalLatencySettings(RandomGeneratorLatencySettings):
    random_type: Literal["continental"] = "continental"
    constant: bool = Field(default=False, description="Whether to use constant latency between continents")

    @classmethod
    def network_class(cls) -> type[Network]:
        return ContinentalLatencyNetwork

    model_config: ClassVar[dict] = {
        "discriminator": "random_type"
    }


class ContinentalLatencyNetwork(RandomLatencyNetwork):
    def __init__(
        self,
        settings: ContinentalLatencySettings,
        output: NetworkOutput,
        simulation_manager: SimulationManager,
        seed: int = 0
    ) -> None:
        super().__init__(settings, output, simulation_manager, seed)

        self.continent_latency_manager = ContinentLatencyManager()

    @property
    def config(self) -> ContinentalLatencySettings:
        return self._settings

    def _generate_random_latency(self, message: Message) -> float:
        assert message.source_node in self.locations
        assert message.dest_node in self.locations

        source = self.locations[message.source_node].continent
        dest = self.locations[message.dest_node].continent
        if self.config.constant:
            return self.continent_latency_manager.get_base_latency_ms(
                source_continent=source,
                dest_continent=dest
            )

        random_generator = self._get_random_generator(message)
        return self.continent_latency_manager.generate_latency(
            source_continent=source,
            dest_continent=dest,
            random_generator=random_generator
        )
