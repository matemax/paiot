"""Exercise both completion delivery modes through their public asyncio interfaces."""

import asyncio
import contextvars
import functools
import subprocess
import sys
import threading
import time
import traceback
import unittest

from paiot import AIOTPool
from paiot.pool import EVENTFD_SUPPORTED


class ExecutorTests(unittest.IsolatedAsyncioTestCase):
    """Run executor lifecycle and asyncio interoperability cases for each wakeup mode."""

    modes = ("eventfd", "poll") if EVENTFD_SUPPORTED else ("poll",)

    def test_pool_requires_running_loop(self):
        """Fail at construction when no asyncio loop is running."""
        with self.assertRaisesRegex(RuntimeError, "no running event loop"):
            AIOTPool(1)

    async def test_default_backend(self):
        """Select eventfd where available and polling on the other targets."""
        with AIOTPool(1) as pool:
            future = pool.run(pow, 2, 4)
            self.assertEqual(pool._fd is not None, EVENTFD_SUPPORTED)
            self.assertEqual(await future, 16)

    @unittest.skipIf(EVENTFD_SUPPORTED, "eventfd is supported")
    async def test_explicit_unsupported_eventfd(self):
        """Reject eventfd explicitly on a poll-only build."""
        with self.assertRaisesRegex(NotImplementedError, "eventfd is unavailable"):
            AIOTPool(1, wakeup="eventfd")

    async def test_future_protocol(self):
        """Await multiple consumers of one future and inspect its completed value."""
        loop = asyncio.get_running_loop()
        for mode in self.modes:
            with self.subTest(mode=mode), AIOTPool(2, wakeup=mode) as pool:
                future = pool.run(pow, 2, 5)
                self.assertTrue(asyncio.isfuture(future))
                self.assertIs(future.get_loop(), loop)
                self.assertIs(asyncio.ensure_future(future), future)

                async def consume():
                    """Await the shared future and return its value."""
                    return await future

                self.assertEqual(await asyncio.gather(consume(), consume()), [32, 32])
                self.assertEqual(await future, 32)
                self.assertTrue(future.done())
                self.assertFalse(future.cancel())
                self.assertEqual(future.result(), 32)
                self.assertIsNone(future.exception())

    async def test_atomic_completion_precedes_loop_notification(self):
        """Observe the worker's published value while the event loop is still in this test."""
        for mode in self.modes:
            with self.subTest(mode=mode), AIOTPool(1, wakeup=mode) as pool:
                future = pool.run(pow, 3, 3)
                deadline = time.monotonic() + 2
                while not future.done() and time.monotonic() < deadline:
                    time.sleep(0.001)
                self.assertTrue(future.done())
                self.assertEqual(future.result(), 27)

    async def test_exception_and_worker_reuse(self):
        """Propagate the original exception and its traceback while keeping the worker usable."""
        for mode in self.modes:
            with self.subTest(mode=mode), AIOTPool(1, wakeup=mode) as pool:
                error = ValueError("boom")
                for failure in (error, StopIteration("stop")):
                    future = pool.run(self.raise_error, failure)
                    try:
                        await future
                    except (ValueError, RuntimeError) as caught:
                        self.assertIs(future.exception(), caught)
                        self.assertIsNotNone(caught.__traceback__)
                        if isinstance(failure, StopIteration):
                            self.assertIs(caught.__cause__, failure)
                        else:
                            self.assertIs(caught, error)
                            frames = traceback.extract_tb(caught.__traceback__)
                            self.assertEqual(frames[-1].name, "raise_error")
                    else:
                        self.fail("failed callable did not raise")
                self.assertEqual(await pool.run(abs, -7), 7)

    async def test_callbacks_and_context(self):
        """Deliver callbacks in order with the registered context and the original future."""
        context = contextvars.ContextVar("test")
        for mode in self.modes:
            with self.subTest(mode=mode), AIOTPool(1, wakeup=mode) as pool:
                gate = threading.Event()
                future = pool.run(gate.wait, 2)
                seen = []

                def record(label, completed):
                    """Append a callback's label, context value and completed future."""
                    seen.append((label, context.get(), completed))

                try:
                    context.set("registration")
                    future.add_done_callback(functools.partial(record, "pending"))
                    future.add_done_callback(seen.append)
                    self.assertEqual(future.remove_done_callback(seen.append), 1)
                    self.assertFalse(future.done())
                    with self.assertRaises(asyncio.InvalidStateError):
                        future.result()
                finally:
                    gate.set()
                await future
                context.set("completion")
                future.add_done_callback(functools.partial(record, "done"))
                self.assertEqual(seen, [("pending", "registration", future)])
                await asyncio.sleep(0)
                self.assertEqual(seen, [("pending", "registration", future), ("done", "completion", future)])

    async def test_run_many_preserves_order_on_one_worker(self):
        """Consume the iterable and run each call on the same worker in input order."""
        loop_thread = threading.get_ident()

        def inputs():
            """Yield the producing thread ID and each value in the batch."""
            for value in (3, 1, 2):
                yield threading.get_ident(), value

        def record(item):
            """Return the call's thread ID together with the original input."""
            return threading.get_ident(), *item

        for mode in self.modes:
            with self.subTest(mode=mode), AIOTPool(2, wakeup=mode) as pool:
                result = await pool.run_many(record, inputs())
                worker = result[0][0]
                self.assertNotEqual(worker, loop_thread)
                self.assertEqual(result, [(worker, worker, 3), (worker, worker, 1), (worker, worker, 2)])
                self.assertEqual(await pool.run_many(record, []), [])

    async def test_run_many_stops_at_first_error(self):
        """Return the original exception and leave the remaining arguments unprocessed."""
        for mode in self.modes:
            with self.subTest(mode=mode), AIOTPool(1, wakeup=mode) as pool:
                visited = []
                failure = ValueError("bad item")

                def process(item):
                    """Record each item and raise the batch's exception for item two."""
                    visited.append(item)
                    if item == 2:
                        raise failure
                    return item

                future = pool.run_many(process, [1, 2, 3])
                with self.assertRaises(ValueError) as caught:
                    await future
                self.assertIs(caught.exception, failure)
                self.assertEqual(visited, [1, 2])
                self.assertEqual(await pool.run_many(abs, [-4]), [4])

    async def test_run_many_propagates_iterator_error(self):
        """Expose failure while consuming the input through the returned future."""
        def inputs():
            """Yield one value before raising an iteration error."""
            yield -1
            raise RuntimeError("could not read next item")

        for mode in self.modes:
            with self.subTest(mode=mode), AIOTPool(1, wakeup=mode) as pool:
                future = pool.run_many(abs, inputs())
                with self.assertRaisesRegex(RuntimeError, "could not read next item"):
                    await future

    async def test_task_cancellation_skips_queued_job(self):
        """Cancel an awaiting Task and verify its queued callable is never invoked."""
        for mode in self.modes:
            with self.subTest(mode=mode), AIOTPool(1, wakeup=mode) as pool:
                gate = threading.Event()
                started = threading.Event()
                ran = threading.Event()
                busy = pool.run(self.block_worker, started, gate)
                future = pool.run(ran.set)

                async def wait_on_future():
                    """Wait on the queued future and let Task cancellation propagate to it."""
                    await future

                try:
                    self.assertTrue(started.wait(2))
                    task = asyncio.create_task(wait_on_future())
                    await asyncio.sleep(0)
                    task.cancel("cancel queued work")
                    with self.assertRaisesRegex(asyncio.CancelledError, "cancel queued work"):
                        await task
                    self.assertTrue(future.cancelled())
                    with self.assertRaisesRegex(asyncio.CancelledError, "cancel queued work"):
                        future.exception()
                finally:
                    gate.set()
                await busy
                await pool.run(lambda: None)
                self.assertFalse(ran.is_set())

    async def test_running_cancellation_discards_result(self):
        """Cancel a running future while allowing its callable to finish normally."""
        for mode in self.modes:
            with self.subTest(mode=mode), AIOTPool(1, wakeup=mode) as pool:
                gate = threading.Event()
                started = threading.Event()
                future = pool.run(self.block_worker, started, gate)
                try:
                    self.assertTrue(started.wait(2))
                    self.assertTrue(future.cancel())
                finally:
                    gate.set()
                self.assertEqual(await pool.run(abs, -5), 5)
                self.assertTrue(future.cancelled())
                self.assertFalse(future.cancel())

    async def test_shutdown_drains_and_rejects_submission(self):
        """Join workers, keep every accepted result, and reject work after idempotent shutdown."""
        for mode in self.modes:
            with self.subTest(mode=mode), AIOTPool(2, wakeup=mode) as pool:
                futures = [pool.run(pow, i, 2) for i in range(50)]
                batch = pool.run_many(abs, [-1, -2])
                pool.shutdown()
                pool.shutdown()
                with self.assertRaisesRegex(RuntimeError, "after shutdown"):
                    pool.run(abs, -1)
                with self.assertRaisesRegex(RuntimeError, "after shutdown"):
                    pool.run_many(abs, [-1])
                self.assertEqual(await asyncio.gather(*futures), [i * i for i in range(50)])
                self.assertEqual(await batch, [1, 2])

    async def test_shutdown_cancels_only_queued_jobs(self):
        """Cancel a queued job at shutdown and finish the running callable."""
        for mode in self.modes:
            with self.subTest(mode=mode), AIOTPool(1, wakeup=mode) as pool:
                gate = threading.Event()
                started = threading.Event()
                busy = pool.run(self.block_worker, started, gate)
                ran = threading.Event()
                queued = pool.run(ran.set)
                batch = pool.run_many(lambda _: ran.set(), [1, 2])
                self.assertTrue(started.wait(2))

                def release_on_cancel():
                    """Release the running worker once shutdown cancels the queued future."""
                    deadline = time.monotonic() + 1
                    while not queued.cancelled() and time.monotonic() < deadline:
                        time.sleep(0.001)
                    gate.set()

                releaser = threading.Thread(target=release_on_cancel)
                releaser.start()
                try:
                    pool.shutdown(cancel_futures=True)
                finally:
                    gate.set()
                    releaser.join()
                self.assertTrue(busy.result())
                self.assertTrue(queued.cancelled())
                self.assertTrue(batch.cancelled())
                self.assertFalse(ran.is_set())

    async def test_polling_and_thread_local_state(self):
        """Confirm a Rust worker retains Python thread-local data across jobs."""
        local = threading.local()
        with AIOTPool(1, wakeup="poll") as pool:
            await pool.run(setattr, local, "value", 42)
            self.assertEqual(await pool.run(getattr, local, "value"), 42)

    async def test_poll_uses_one_timer_for_the_batch(self):
        """Share a timer across jobs and stop polling after delivery."""
        with AIOTPool(1, wakeup="poll") as pool:
            first = pool.run(abs, -2)
            timer = pool._timer
            self.assertIsNotNone(timer)
            second = pool.run(abs, -3)
            self.assertIs(pool._timer, timer)
            self.assertEqual(await asyncio.gather(first, second), [2, 3])
            self.assertIsNone(pool._timer)

    async def test_zero_poll_interval(self):
        """Schedule a next-turn check when the poll interval is zero."""
        gate = threading.Event()
        with AIOTPool(1, wakeup="poll", poll_interval=0) as pool:
            future = pool.run(gate.wait, 2)
            timer = pool._timer
            try:
                await asyncio.sleep(0)
                self.assertIsNot(pool._timer, timer)
            finally:
                gate.set()
            self.assertTrue(await future)

    def test_interpreter_exit_joins_workers(self):
        """Finish a queued job in a subprocess that exits without explicitly closing its pool."""
        command = """
import asyncio
from time import sleep
from paiot import AIOTPool

async def main():
    def job():
        sleep(0.03)
        print("finished", flush=True)

    AIOTPool(1).run(job)

asyncio.run(main())
"""
        result = subprocess.run([sys.executable, "-c", command], check=True, capture_output=True, timeout=5)
        self.assertEqual(result.stdout.strip(), b"finished")

    @staticmethod
    def raise_error(error):
        """Raise the given exception in a worker."""
        raise error

    @staticmethod
    def block_worker(started, gate):
        """Signal startup and return whether the release event arrived before the timeout."""
        started.set()
        return gate.wait(2)
