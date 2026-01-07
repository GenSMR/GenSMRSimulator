from __future__ import annotations
from abc import ABC
from pydantic import Field, dataclasses


@dataclasses.dataclass
class Payload(ABC):
    sent_time: float = Field(default=-1, init=False, kw_only=True)
    arrived_time: float = Field(default=-1, init=False, kw_only=True)
    processed: bool = Field(default=True, init=False, kw_only=True)
    begin_working_time: float = Field(default=-1, init=False, kw_only=True)
    end_working_time: float = Field(default=-1, init=False, kw_only=True)

    def working_time(self) -> float:
        assert self.end_working_time >= 0 and self.begin_working_time >= 0
        return self.end_working_time - self.begin_working_time

    @property
    def payload_type(self) -> str:
        return self.__class__.__name__
