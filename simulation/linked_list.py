
from __future__ import annotations
from collections.abc import Callable
from typing import Any, Generator, Generic, TypeVar


T = TypeVar('T')


class LinkedListNode(Generic[T]):
    def __init__(
        self,
        value: T,
        next_node: LinkedListNode[T] = None,
        prev_node: LinkedListNode[T] = None
    ):
        self._value = value
        self._next_node = next_node
        self._prev_node = prev_node

        if next_node:
            next_node._prev_node = self
        if prev_node:
            prev_node._next_node = self


class LinkedList(Generic[T]):
    def __init__(self):
        self._head: LinkedListNode[T] = None
        self._tail: LinkedListNode[T] = None
        self._size = 0
        self._predicate: Callable[[T], bool] = None
        self._current_predicate_node: LinkedListNode[T] = None

    def is_empty(self) -> bool:
        return self._size == 0

    def get_head_ref(self) -> LinkedListNode[T] | None:
        return self._head

    def append_end(self, value: T):
        node = LinkedListNode(
            value=value,
            next_node=None,
            prev_node=self._tail
        )
        self._tail = node
        self._size += 1
        if self._head is None:
            self._head = node
        return node

    def pop_head(self) -> T:
        if not self._head:
            raise IndexError('pop from empty LinkedList')
        return self.remove(self._head)

    def remove(self, node: LinkedListNode[T]) -> T:
        assert node is not None
        value = node._value

        if self._current_predicate_node == node:
            self._current_predicate_node = node._next_node

        if node._prev_node:
            node._prev_node._next_node = node._next_node
        else:
            self._head = node._next_node

        if node._next_node:
            node._next_node._prev_node = node._prev_node
        else:
            self._tail = node._prev_node

        self._size -= 1
        return value

    def __iter__(self) -> Generator[T, Any, None]:
        current = self._head
        while current:
            yield current._value
            current = current._next_node

    def __len__(self):
        return self._size

    def update_predicate(self, predicate: Callable[[T], bool]):
        self._predicate = predicate
        self._current_predicate_node = self._head

    def find_next_match_by_predicate(self) -> LinkedListNode[T] | None:
        if not self._predicate:
            raise RuntimeError("Predicate function is not set.")

        while self._current_predicate_node and not self._predicate(self._current_predicate_node._value):
            self._current_predicate_node = self._current_predicate_node._next_node
        return self._current_predicate_node

    def clear(self):
        self._head = self._tail = self._current_predicate_node = None
        self._size = 0
