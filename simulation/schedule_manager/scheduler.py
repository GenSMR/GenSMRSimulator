from __future__ import annotations
from dataclasses import field, dataclass
import heapq
from typing import Callable


global_event_counter = 0


@dataclass
class ScheduledMethod:
    method: Callable
    args: tuple = field(init=False)
    kwargs: dict = field(init=False)

    def __call__(self, *args, **kwargs):
        self.args = args
        self.kwargs = kwargs

    def execute(self, scheduler: Scheduler) -> None:
        scheduler.reset_future_time()
        self.method(*self.args, **self.kwargs)


class Scheduler:
    _event_queue: list[tuple[float, int, ScheduledMethod]]
    _current_time: float = 0.0
    _temp_time: float = 0.0
    _event_counter: int = 0
    _max_size: int = 0

    def __init__(self):
        self._event_queue = []

    def is_empty(self) -> bool:
        return not self._event_queue

    def _insert_to_queue(self, time: float, event: ScheduledMethod) -> None:
        heapq.heappush(self._event_queue, (time, self._event_counter, event))
        self._event_counter += 1
        self._max_size = max(self._max_size, len(self._event_queue))

    def schedule_now(self, method: Callable) -> ScheduledMethod:
        scheduled_method = ScheduledMethod(method)
        self._insert_to_queue(self.get_current_time(), scheduled_method)
        return scheduled_method

    def schedule_later(self, method: Callable, delay: float) -> ScheduledMethod:
        assert delay > 0
        scheduled_method = ScheduledMethod(method)
        self._insert_to_queue(self.get_current_time() + delay, scheduled_method)
        return scheduled_method

    def increase_time(self, time: float):
        self._temp_time += time

    def get_current_time(self) -> float:
        return self._temp_time

    def execute_next(self) -> bool:
        if self.is_empty():
            return False
        self._current_time, _, event = heapq.heappop(self._event_queue)
        event.execute(self)
        return True

    def reset_future_time(self):
        self._temp_time = self._current_time
