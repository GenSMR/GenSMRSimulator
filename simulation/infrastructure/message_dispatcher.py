from copy import copy
from abc import ABC, abstractmethod
from typing import Generic, TypeVar
from simulation.infrastructure.message import Message, NetworkID
from simulation.infrastructure.payload import Payload
from simulation.infrastructure.networks.networks import Network


AddressType = TypeVar('AddressType')


class MessageDispatcher(ABC, Generic[AddressType]):
    _destinations: dict[AddressType, NetworkID]

    def __init__(self, network_id: NetworkID, network: Network) -> None:
        self._network_id = network_id
        self._network = network
        self._destinations: dict[AddressType, NetworkID] = {}

    def initialize_destinations(self, destinations: dict[AddressType, NetworkID]) -> None:
        self._destinations = destinations

    def send_to_all(self, payload: Payload) -> None:
        for dest in self._destinations.values():
            if dest == self._network_id:
                continue
            self._send_payload(copy(payload), dest)

    def send_to_address(self, payload: Payload, address: AddressType) -> None:
        self._send_payload(copy(payload), self._destinations[address])

    @abstractmethod
    def _send_payload(self, payload: Payload, node_id: NetworkID):
        raise NotImplementedError


class FastMessageDispatcher(MessageDispatcher):
    def _send_payload(self, payload: Payload, network_id: NetworkID) -> None:
        message = Message(
            source_node=self._network_id,
            dest_node=network_id,
            payload=payload
        )
        self._network.send_message(message)
