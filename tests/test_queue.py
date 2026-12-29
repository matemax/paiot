"""Exercise the async queue's FIFO, wakeup, cancellation and shutdown contracts."""

import asyncio
import gc
import unittest
import weakref

import paiot
from paiot import AIOTQueue, QueueEmpty, QueueFull, QueueShutDown


class QueueTests(unittest.IsolatedAsyncioTestCase):
    """Cover both immediate operations and interactions between waiting tasks."""

    def test_nowait_fifo_and_capacity(self):
        """Preserve payload identity and distinguish empty, full and unbounded queues."""
        queue = AIOTQueue[object](2)
        value = object()
        self.assertEqual(queue.maxsize, 2)
        self.assertTrue(queue.empty())
        with self.assertRaises(asyncio.QueueEmpty):
            queue.get_nowait()

        queue.put_nowait(None)
        queue.put_nowait(value)
        self.assertEqual(queue.qsize(), 2)
        self.assertTrue(queue.full())
        with self.assertRaises(asyncio.QueueFull):
            queue.put_nowait(object())

        self.assertIsNone(queue.get_nowait())
        self.assertIs(queue.get_nowait(), value)
        queue.task_done()
        queue.task_done()
        with self.assertRaises(ValueError):
            queue.task_done()

        for capacity in (0, -1):
            with self.subTest(capacity=capacity):
                queue = AIOTQueue(capacity)
                queue.put_nowait(value)
                self.assertFalse(queue.full())

    async def test_waiting_getters_and_putters(self):
        """Wake blocked consumers and producers in order when items or slots become available."""
        queue = AIOTQueue[int](1)
        readers = [asyncio.create_task(queue.get()) for _ in range(2)]
        await asyncio.sleep(0)
        self.assertTrue(all(not reader.done() for reader in readers))
        for value in (1, 2):
            await queue.put(value)
        self.assertEqual(await asyncio.wait_for(asyncio.gather(*readers), 1), [1, 2])

        queue.put_nowait(3)
        writers = [asyncio.create_task(queue.put(value)) for value in (4, 5)]
        await asyncio.sleep(0)
        self.assertTrue(all(not writer.done() for writer in writers))
        self.assertEqual([await asyncio.wait_for(queue.get(), 1) for _ in range(3)], [3, 4, 5])
        await asyncio.wait_for(asyncio.gather(*writers), 1)

    async def test_cancel_after_waking_getter(self):
        """Pass the readiness signal onward when the chosen consumer is cancelled."""
        queue = AIOTQueue[int]()
        first, second = [asyncio.create_task(queue.get()) for _ in range(2)]
        await asyncio.sleep(0)
        queue.put_nowait(1)
        first.cancel()
        with self.assertRaises(asyncio.CancelledError):
            await first
        self.assertEqual(await asyncio.wait_for(second, 1), 1)
        self.assertTrue(queue.empty())

    async def test_get_many_waits_and_drains_up_to_limit_in_order(self):
        """Wait on an empty queue, then leave any ready items beyond n queued."""
        queue = AIOTQueue[int]()
        reader = asyncio.create_task(queue.get_many(2))
        await asyncio.sleep(0)
        self.assertFalse(reader.done())
        for value in (1, 2, 3):
            queue.put_nowait(value)
        self.assertEqual(await asyncio.wait_for(reader, 1), [1, 2])
        self.assertEqual(queue.get_nowait(), 3)

    async def test_get_many_returns_partial_batch_after_first_item(self):
        """Return as soon as the first item is available, even if it is None."""
        queue = AIOTQueue()
        reader = asyncio.create_task(queue.get_many(10))
        await asyncio.sleep(0)
        queue.put_nowait(None)
        self.assertEqual(await asyncio.wait_for(reader, 1), [None])
        queue.task_done()
        await asyncio.wait_for(queue.join(), 1)

    async def test_get_many_wakes_a_putter_for_each_freed_slot(self):
        """Release as many blocked writers as the batch removed queued items."""
        queue = AIOTQueue[int](3)
        for value in range(3):
            queue.put_nowait(value)
        writers = [asyncio.create_task(queue.put(value)) for value in (3, 4, 5)]
        await asyncio.sleep(0)
        self.assertEqual(await queue.get_many(2), [0, 1])
        await asyncio.wait_for(asyncio.gather(*writers[:2]), 1)
        self.assertFalse(writers[2].done())
        self.assertEqual(queue.get_nowait(), 2)
        await asyncio.wait_for(writers[2], 1)
        self.assertEqual(await queue.get_many(3), [3, 4, 5])

    async def test_get_many_rejects_nonpositive_n(self):
        """Reject invalid batch sizes before consuming an item."""
        queue = AIOTQueue[int]()
        queue.put_nowait(1)
        for size in (0, -1):
            with self.subTest(size=size), self.assertRaises(ValueError):
                await queue.get_many(size)
        self.assertEqual(queue.get_nowait(), 1)

    async def test_get_many_drains_gracefully_shut_down_queue(self):
        """Return the remaining partial batch and raise on the next empty read."""
        queue = AIOTQueue[int]()
        queue.put_nowait(1)
        queue.shutdown()
        self.assertEqual(await queue.get_many(10), [1])
        with self.assertRaises(QueueShutDown):
            await queue.get_many(10)

    async def test_cancel_after_waking_putter(self):
        """Pass a freed slot onward when the chosen producer is cancelled."""
        queue = AIOTQueue[int](1)
        queue.put_nowait(1)
        first, second = [asyncio.create_task(queue.put(value)) for value in (2, 3)]
        await asyncio.sleep(0)
        self.assertEqual(queue.get_nowait(), 1)
        first.cancel()
        with self.assertRaises(asyncio.CancelledError):
            await first
        await asyncio.wait_for(second, 1)
        self.assertEqual(queue.get_nowait(), 3)

    async def test_timeout_unlinks_blocked_getter(self):
        """Allow a new receiver to make progress after a blocked get times out."""
        queue = AIOTQueue[int]()
        with self.assertRaises(TimeoutError):
            await asyncio.wait_for(queue.get(), 0.001)
        receiver = asyncio.create_task(queue.get())
        await asyncio.sleep(0)
        queue.put_nowait(1)
        self.assertEqual(await asyncio.wait_for(receiver, 1), 1)

    async def test_join_wakes_after_all_work(self):
        """Treat dequeued work as unfinished and wake all joiners after task_done."""
        queue = AIOTQueue[int]()
        queue.put_nowait(1)
        self.assertEqual(queue.get_nowait(), 1)
        joins = [asyncio.create_task(queue.join()) for _ in range(3)]
        await asyncio.sleep(0)
        self.assertTrue(all(not task.done() for task in joins))
        joins[0].cancel()
        with self.assertRaises(asyncio.CancelledError):
            await joins[0]
        queue.task_done()
        await asyncio.wait_for(asyncio.gather(*joins[1:]), 1)

    async def test_graceful_shutdown_drains_and_wakes(self):
        """Reject waiting producers and preserve queued work until all items are read."""
        queue = AIOTQueue[int](1)
        queue.put_nowait(1)
        writer = asyncio.create_task(queue.put(2))
        await asyncio.sleep(0)
        queue.shutdown()
        with self.assertRaises(QueueShutDown):
            await asyncio.wait_for(writer, 1)
        with self.assertRaises(QueueShutDown):
            queue.put_nowait(3)
        self.assertEqual(await queue.get(), 1)
        queue.task_done()
        await asyncio.wait_for(queue.join(), 1)
        with self.assertRaises(QueueShutDown):
            await queue.get()

    async def test_shutdown_wakes_empty_queue_reader(self):
        """Unblock a reader even when shutdown happens without enqueuing any items."""
        queue = AIOTQueue()
        reader = asyncio.create_task(queue.get())
        await asyncio.sleep(0)
        queue.shutdown()
        with self.assertRaises(QueueShutDown):
            await asyncio.wait_for(reader, 1)

    async def test_immediate_shutdown_only_discards_queued_work(self):
        """Drop buffered items and release join only after an in-flight job is complete."""
        queue = AIOTQueue[int]()
        queue.put_nowait(1)
        queue.put_nowait(2)
        self.assertEqual(queue.get_nowait(), 1)
        joiner = asyncio.create_task(queue.join())
        await asyncio.sleep(0)
        queue.shutdown(immediate=True)
        self.assertTrue(queue.empty())
        self.assertFalse(joiner.done())
        with self.assertRaises(QueueShutDown):
            queue.get_nowait()
        queue.task_done()
        await asyncio.wait_for(joiner, 1)

    def test_queue_exceptions_are_public(self):
        """Use stdlib exceptions where they are available on the running Python."""
        self.assertIs(QueueEmpty, asyncio.QueueEmpty)
        self.assertIs(QueueFull, asyncio.QueueFull)
        self.assertTrue(issubclass(paiot.QueueShutDown, Exception))
        if hasattr(asyncio, "QueueShutDown"):
            self.assertIs(QueueShutDown, asyncio.QueueShutDown)

    def test_collects_cycles_with_items(self):
        """Allow Python to collect a reference cycle through native queue storage."""

        class Payload:
            """Holds a reference back to its queue."""

        queue = AIOTQueue()
        value = Payload()
        value.queue = queue
        queue.put_nowait(value)
        reference = weakref.ref(value)
        del queue, value
        gc.collect()
        self.assertIsNone(reference())
