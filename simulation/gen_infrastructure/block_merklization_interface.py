from abc import ABC, abstractmethod
from pydantic import dataclasses
from simulation.infrastructure.payload import Payload
from simulation.gen_infrastructure.processing_unit import MatrixID


@dataclasses.dataclass
class MerklePayload(Payload):
    block_number: int
    source_node: MatrixID
    merkle_hash: str

    def __repr__(self) -> str:
        return f"{self.payload_type} from {self.source_node} in block {self.block_number}"


class BlockMerklizationHandler(ABC):
    @abstractmethod
    def send_merklization(self, payload: MerklePayload) -> None:
        """Sends merklization payload to the appropriate recipients"""

    @abstractmethod
    def receive_merklization(self, payload: MerklePayload) -> None:
        """Handles received merklization payload"""

    @abstractmethod
    def is_ready(self) -> bool:
        """Checks if the merklization process is ready"""

    @abstractmethod
    def total_cluster_merklization(self) -> str:
        """Calculates the total merklization hash for the cluster"""
