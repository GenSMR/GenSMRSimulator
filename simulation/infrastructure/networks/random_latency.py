from __future__ import annotations
from abc import ABC
from typing import TYPE_CHECKING
import numpy
from pydantic import Field
from simulation.infrastructure.message import Message
from simulation.infrastructure.networks.networks import Network, NetworkSettings, NetworkOutput

if TYPE_CHECKING:
    from simulation.simulation_manager import SimulationManager


ValidatorNetworkPayloadTypes: dict[str, int] = {
    "NoConsensusBlockProposal": 0,
    "OrderProposal": 1,
    "Propose": 2,
    "Prepare": 3,
    "Commit": 4,
}


class RandomGeneratorLatencySettings(NetworkSettings):
    random_seed: int = Field(
        default=0xDEADBEEF,
        description="Seed for the random number generator used in the network"
    )
    extremely_deterministic: bool = Field(
        default=False,
        description="If true, all network messages will have deterministic latency",
    )

    @classmethod
    def network_class(cls) -> type[Network]:
        return RandomLatencyNetwork


class RandomLatencyNetwork(Network, ABC):
    def __init__(
        self,
        settings: RandomGeneratorLatencySettings,
        output: NetworkOutput,
        simulation_manager: SimulationManager,
        seed: int = 0
    ) -> None:
        super().__init__(settings, output, simulation_manager)

        self._global_random_seed = simulation_manager.settings.global_random_seed
        if not settings.extremely_deterministic:
            self._random_generator = numpy.random.default_rng(
                (settings.random_seed ^ simulation_manager.settings.global_random_seed) + seed
            )

    @property
    def config(self) -> RandomGeneratorLatencySettings:
        return self._settings

    def _get_random_generator(self, message: Message) -> numpy.random.Generator:
        if self.config.extremely_deterministic:
            assert message.payload.payload_type in ValidatorNetworkPayloadTypes
            seed = (
                self.config.random_seed ^ self._global_random_seed,
                ValidatorNetworkPayloadTypes[message.payload.payload_type],
                message.source_node,
                message.dest_node,
            )
            seed = hash(seed) & 0xFFFFFFFF
            return numpy.random.default_rng(seed)
        else:
            return self._random_generator
