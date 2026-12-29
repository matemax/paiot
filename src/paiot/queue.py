"""A FIFO queue for asyncio with a Rust-backed data path."""

import asyncio

from ._core import QueueEmpty, QueueFull, QueueShutDown, _QueueCore

_GETTER = 0
_PUTTER = 1
_JOINER = 2


class AIOTQueue[T](_QueueCore):
    """A FIFO for one event loop. maxsize bounds queued items when it is positive."""

    __slots__ = ("_loop",)

    def __init__(self, maxsize: int = 0) -> None:
        """Initialize loop binding for the queue with the supplied maximum size."""
        self._loop = None

    async def put(self, item: T) -> None:
        """Enqueue item, waiting for capacity if necessary."""
        while not self._try_put(item):
            await self._wait(_PUTTER)

    async def get(self) -> T:
        """Return the oldest item, waiting if the queue is empty."""
        while (item := self._try_get()) is None:
            await self._wait(_GETTER)
        return item[0]

    async def get_many(self, n: int) -> list[T]:
        """Wait for one item, then return up to n ready items in FIFO order."""
        while (items := self._try_get_many(n)) is None:
            await self._wait(_GETTER)
        return items

    async def join(self) -> None:
        """Wait for all currently unfinished work to be marked complete."""
        if self._has_unfinished():
            await self._wait(_JOINER)

    async def _wait(self, kind: int) -> None:
        """Wait for the given condition and repair its wakeup on cancellation."""
        loop = asyncio.get_running_loop()
        if self._loop is None:
            self._loop = loop
        elif self._loop is not loop:
            raise RuntimeError("AIOTQueue is bound to another event loop")
        waiter = loop.create_future()
        if self._add_waiter(kind, waiter):
            try:
                await waiter
            except BaseException:
                self._cancel_waiter(kind, waiter)
                raise
