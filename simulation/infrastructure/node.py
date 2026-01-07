from __future__ import annotations
from collections import deque
from functools import singledispatchmethod
from typing import TYPE_CHECKING
from pydantic import BaseModel, Field
from simulation.infrastructure.payload import Payload


if TYPE_CHECKING:
    from simulation.simulation_manager import SimulationManager


class NodeOutput(BaseModel):
    max_queue_size: int = Field(default=0, init=False)


class Node:
    output: NodeOutput

    def __init__(self,
                 simulation_manager: SimulationManager) -> None:
        self._incoming_payload: deque[Payload] = deque()
        self.busy = None
        self.simulation_manager = simulation_manager
        self.processed_payloads: list[Payload] = []

        self._last_idle_time: float = 0.0

    @singledispatchmethod
    def _process_payload(self, payload: Payload) -> bool:
        raise NotImplementedError(f"Processing for {payload.payload_type} is not implemented in "
                                  f"{self.__class__.__name__}")

    def receive_payload(self, payload: Payload, immediate: bool = False):
        payload.arrived_time = self.simulation_manager.scheduler.get_current_time()
        if self.busy is not None:
            self._insert_payload(payload, at_front=immediate)
        else:
            self._handle_payload(payload)

    def _insert_payload(self, payload: Payload, at_front: bool = False):
        if at_front:
            self._incoming_payload.appendleft(payload)
        else:
            self._incoming_payload.append(payload)
        if self.output.max_queue_size < len(self._incoming_payload):
            self.output.max_queue_size = len(self._incoming_payload)

    def _mark_free(self):
        self.busy = None
        payload = self._pick_next_payload()
        if payload is None:
            return
        self._handle_payload(payload)

    def _pick_next_payload(self) -> Payload | None:
        if not self._incoming_payload:
            return None
        return self._incoming_payload.popleft()

    def _handle_payload(self, payload: Payload):
        self.busy = payload
        begin_time = self.simulation_manager.scheduler.get_current_time()
        payload.processed = self._process_payload(payload)
        if payload.processed:
            if payload.begin_working_time == -1:
                payload.begin_working_time = begin_time
                payload.end_working_time = self.simulation_manager.scheduler.get_current_time()
            if self.simulation_manager.flags.save_all_payloads:
                self.processed_payloads.append(payload)
        self.simulation_manager.scheduler.schedule_now(self._mark_free)()
