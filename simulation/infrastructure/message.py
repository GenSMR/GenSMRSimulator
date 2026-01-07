from dataclasses import dataclass, field
from simulation.infrastructure.payload import Payload


@dataclass(frozen=True)
class NetworkID:
    """Base class for network node identifiers. Subclasses add specific fields."""
    pass


@dataclass
class Message:
    source_node: NetworkID
    dest_node: NetworkID
    payload: Payload

    latency: float = field(default=-1, init=False)
    arrival_time: float = field(default=-1, init=False)

    def __repr__(self) -> str:
        return f"{self.payload} sent to {self.dest_node}"
