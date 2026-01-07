from typing import Literal
from pydantic import Field
from simulation.infrastructure.message import Message
from simulation.infrastructure.networks.networks import Network, NetworkSettings


class ConstantLatencySettings(NetworkSettings):
    random_type: Literal["constant"] = "constant"
    constant_latency: float = Field(
        ge=0.0,
        description="Constant latency value for the network"
    )

    @classmethod
    def network_class(cls) -> type[Network]:
        return ConstantLatencyNetwork

    model_config = {
        "discriminator": "random_type"
    }


class ConstantLatencyNetwork(Network):
    @property
    def config(self) -> ConstantLatencySettings:
        return self._settings

    def _generate_random_latency(self, message: Message) -> float:
        return self.config.constant_latency
