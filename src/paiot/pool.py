"""Run Python callables on Rust workers and await their results in asyncio."""

import asyncio
import atexit
import math
import threading

from ._core import EVENTFD_SUPPORTED, NativePool

_active_pools = set()


class AIOTPool:
    """Owns the Rust workers, pending count and notifier for one asyncio event loop."""

    def __init__(self, max_workers, *, wakeup=None, poll_interval=0.001):
        """Start max_workers threads with eventfd delivery or a shared polling timer."""
        if wakeup is None:
            wakeup = "eventfd" if EVENTFD_SUPPORTED else "poll"
        if wakeup not in ("eventfd", "poll"):
            raise ValueError("wakeup must be 'eventfd' or 'poll'")
        if not math.isfinite(poll_interval) or poll_interval < 0:
            raise ValueError("poll_interval must be finite and nonnegative")
        self._poll_interval = poll_interval
        self._pending = 0
        self._timer = None
        self._loop = asyncio.get_running_loop()
        self._owner = threading.get_ident()
        self._native = NativePool(max_workers, wakeup == "eventfd")
        self._fd = self._native.fileno()
        try:
            if self._fd is not None:
                self._loop.add_reader(self._fd, self._native.drain)
        except BaseException:
            self._native.shutdown(False)
            self._native = None
            raise
        _active_pools.add(self)

    def run(self, func, /, *args):
        """Submit func(*args) immediately and return its awaitable result."""
        return self._submit(func, args, False)

    def run_many(self, func, items, /):
        """Apply func(item) to each item on one worker and return an awaitable list of results."""
        return self._submit(func, items, True)

    def _submit(self, func, args, many):
        """Send the callable and input to the native pool and return its result future."""
        if self._native is None:
            raise RuntimeError("cannot schedule work after shutdown")
        if asyncio.get_running_loop() is not self._loop:
            raise RuntimeError("the executor is bound to another event loop")
        future = self._native.submit(self._loop, func, args, many)
        if self._fd is None:
            self._pending += 1
            if self._timer is None:
                self._schedule_poll()
        return future

    def _schedule_poll(self):
        """Schedule one readiness check for all pending jobs."""
        if self._poll_interval:
            self._timer = self._loop.call_later(self._poll_interval, self._poll)
        else:
            self._timer = self._loop.call_soon(self._poll)

    def _poll(self):
        """Deliver a batch and keep polling while there are outstanding jobs."""
        self._timer = None
        if self._native is not None:
            self._pending -= self._native.drain()
            if self._pending:
                self._schedule_poll()

    def shutdown(self, *, cancel_futures=False):
        """Join all workers and optionally cancel jobs still queued, then release loop resources."""
        if threading.get_ident() != self._owner:
            raise RuntimeError("shut down the executor from its event-loop thread")
        native = self._native
        if native is None:
            return
        self._native = None
        try:
            native.shutdown(cancel_futures)
            if not self._loop.is_closed():
                native.drain()
        finally:
            if self._timer is not None:
                self._timer.cancel()
                self._timer = None
            if self._fd is not None and not self._loop.is_closed():
                self._loop.remove_reader(self._fd)
            _active_pools.discard(self)

    def __enter__(self):
        """Return this executor for use inside a with statement."""
        return self

    def __exit__(self, exc_type, exc_value, traceback):
        """Join the workers and propagate any exception from the with statement."""
        self.shutdown()


@atexit.register
def _join_active_pools():
    """Join any remaining workers before CPython finalizes its thread state."""
    for pool in tuple(_active_pools):
        native = pool._native
        if native is not None:
            native.shutdown(False)
