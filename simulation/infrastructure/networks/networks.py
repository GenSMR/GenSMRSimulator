from __future__ import annotations
from abc import ABC, abstractmethod
from collections import defaultdict
from typing import TYPE_CHECKING, Optional

from pydantic import BaseModel, Field
from simulation.infrastructure.networks.continent_latency_manager import Location
from simulation.infrastructure.message import Message, NetworkID


if TYPE_CHECKING:
    from simulation.infrastructure.node import Node
    from simulation.simulation_manager import SimulationManager


class NetworkSettings(BaseModel):
    random_type: str
    track_all_messages: bool = Field(
        default=False,
        description="Whether to track all messages in the network"
    )

    @classmethod
    def network_class(cls) -> type[Network]:
        return Network

    model_config = {
        "discriminator": "random_type"
    }


class NetworkOutput(BaseModel):
    """Output data for the network, currently only counts the number of messages sent."""
    all_messages: list[Message] = Field(default_factory=list)
    total_message_types: dict[str, int] = Field(default_factory=lambda: defaultdict(int))
    total_messages: int = Field(default=0)


class Network(ABC):
    def __init__(self,
                 settings: NetworkSettings,
                 output: NetworkOutput,
                 simulation_manager: SimulationManager,
                 seed: int = 0):
        self._settings = settings
        self._output = output
        self.simulation_manager = simulation_manager
        self._endpoints: dict[NetworkID, Node] = {}
        self.locations: dict[NetworkID, Optional[Location]] = {}

    def register_endpoint(self, node_id: NetworkID, node: Node, location: Location = None) -> None:
        self._endpoints[node_id] = node
        self.locations[node_id] = location

    @property
    def config(self) -> NetworkSettings:
        return self._settings

    @property
    def output(self) -> NetworkOutput:
        return self._output

    def _get_node(self, index: NetworkID) -> Node:
        return self._endpoints[index]

    def send_message(self, message: Message) -> bool:
        message.payload.sent_time = self.simulation_manager.scheduler.get_current_time()
        message.latency = self._generate_random_latency(message)
        assert message.latency > 0.0
        message.arrival_time = message.payload.sent_time + message.latency
        if self.config.track_all_messages:
            self.output.all_messages.append(message)
        self.output.total_messages += 1
        self.output.total_message_types[message.payload.payload_type] += 1
        self.simulation_manager.scheduler.schedule_later(self._message_received, message.latency)(message)
        return True

    def _message_received(self, message: Message) -> None:
        dest_node = self._get_node(message.dest_node)
        dest_node.receive_payload(message.payload)

    @abstractmethod
    def _generate_random_latency(self, message: Message) -> float:
        ...
