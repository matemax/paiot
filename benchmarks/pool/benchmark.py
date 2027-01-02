"""Measure the cost of sending Python calls through a thread pool on Linux."""
import argparse
import asyncio
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
import json
import resource
import threading
import time
import zlib

from paiot import AIOTPool

clock = time.perf_counter_ns


class MeasuredLoop(asyncio.SelectorEventLoop):
    """Measure loop-thread CPU time inside AIOTPool's registered reader callback."""

    drain_cpu_ns = 0
    drained = 0

    def add_reader(self, fd, callback, *args):
        """Register the descriptor callback and measure its CPU time."""
        def measure_drain():
            """Invoke the registered reader and update its resource counters."""
            start = time.thread_time_ns()
            count = callback(*args)
            self.drain_cpu_ns += time.thread_time_ns() - start
            self.drained += count

        return super().add_reader(fd, measure_drain)


@contextmanager
def executor(name, workers):
    """Yield a submit function for the named backend and worker count."""
    loop = asyncio.get_running_loop()
    if name == "stdlib":
        with ThreadPoolExecutor(workers) as pool:
            yield lambda func, *args: loop.run_in_executor(pool, func, *args)
    elif name == "aiomisc":
        from aiomisc import ThreadPoolExecutor as AIOMiscExecutor

        with AIOMiscExecutor(workers) as pool:
            yield pool.submit
    else:
        with AIOTPool(workers, wakeup="poll" if name == "poll" else "eventfd") as pool:
            yield pool.run


def measure():
    """Return wall time, process CPU time and the number of context switches."""
    usage = resource.getrusage(resource.RUSAGE_SELF)
    return clock(), usage.ru_utime + usage.ru_stime, usage.ru_nvcsw + usage.ru_nivcsw


def summarize(start, end, count):
    """Convert the two resource samples and item count into benchmark metrics."""
    seconds = (end[0] - start[0]) / 1e9
    cpu = end[1] - start[1]
    return {
        "items": count,
        "wall_s": seconds,
        "items_s": count / seconds,
        "cpu_pct_one_core": 100 * cpu / seconds,
        "cpu_us_item": 1e6 * cpu / count if count else None,
        "switches": end[2] - start[2],
    }


async def burst(args, submit):
    """Submit the requested short calls and return throughput and resource metrics."""
    if args.workload == "sleep":
        function, value = time.sleep, 0.001
    elif args.workload == "crc":
        function, value = zlib.crc32, bytes(64 * 1024)
    else:
        function, value = abs, -1

    async def batches(total):
        """Submit and await the requested number of calls in bounded groups."""
        for offset in range(0, total, 1024):
            await asyncio.gather(
                *(submit(function, value) for _ in range(min(1024, total - offset)))
            )

    await batches(2048)
    start = measure()
    await batches(args.items)
    return summarize(start, measure(), args.items)


def percentile_us(values, percentile):
    """Return the requested percentile of nanosecond samples in microseconds."""
    return sorted(values)[(len(values) - 1) * percentile // 100] / 1e3


async def serial(args, submit):
    """Send sequential calls and report submission and delivery latency."""
    payload = bytes(64 * 1024)

    def timed_call():
        """Measure the start and end timestamps of one CRC call."""
        started = clock()
        zlib.crc32(payload)
        return started, clock()

    await submit(timed_call)
    starts = []
    completions = []
    start = measure()
    for _ in range(args.items):
        queued_at = clock()
        called_at, returned_at = await submit(timed_call)
        resumed_at = clock()
        starts.append(called_at - queued_at)
        completions.append(resumed_at - returned_at)
    return {
        **summarize(start, measure(), args.items),
        "p99_start_us": percentile_us(starts, 99),
        "p99_us": percentile_us(completions, 99),
    }


async def paced(args, submit):
    """Run paced sources with the requested submit function and report delivery metrics."""
    period = round(1e9 / args.fps)
    epoch = clock() + 100_000_000
    sample_start = epoch + round(args.warmup * 1e9)
    sample_end = sample_start + round(args.seconds * 1e9)
    delays = []

    def wait_until(deadline):
        """Sleep until the supplied deadline and return the actual wake time."""
        delay = deadline - clock()
        if delay > 0:
            time.sleep(delay / 1e9)
        return clock()

    async def producer(phase):
        """Send jobs at the supplied phase and record in-window delivery delays."""
        due = epoch + phase
        while due < sample_end:
            returned_at = await submit(wait_until, due)
            resumed_at = clock()
            if sample_start <= resumed_at < sample_end:
                delays.append(resumed_at - returned_at)
            due += period * max(1, (resumed_at - due) // period + 1)

    tasks = [
        asyncio.create_task(producer(period * i // args.workers))
        for i in range(args.workers)
    ]
    await asyncio.sleep((sample_start - clock()) / 1e9)
    start = measure()
    await asyncio.sleep((sample_end - clock()) / 1e9)
    end = measure()
    await asyncio.gather(*tasks)
    return {
        **summarize(start, end, len(delays)),
        "p99_us": percentile_us(delays, 99),
    }


async def delivery(args, submit):
    """Measure the loop's completion reader CPU time with pre-registered callbacks."""
    loop = asyncio.get_running_loop()
    payload = bytes(64 * 1024)

    async def run_batch(count):
        """Register callbacks on count jobs and wait until they are delivered."""
        gate = threading.Event()
        delivered = asyncio.Event()
        remaining = count

        def advance(_):
            """Count the completed future and signal once all callbacks ran."""
            nonlocal remaining
            remaining -= 1
            if remaining == 0:
                delivered.set()

        # Queue a gate for each worker so every timed job has a callback
        # registered before it can finish.
        barriers = [submit(gate.wait) for _ in range(args.workers)]
        for _ in range(count):
            submit(zlib.crc32, payload).add_done_callback(advance)
        gate.set()
        await delivered.wait()
        await asyncio.gather(*barriers)

    await run_batch(1024)
    drain_cpu = loop.drain_cpu_ns
    drained = loop.drained
    start = measure()
    await run_batch(args.items)
    count = loop.drained - drained
    return {
        **summarize(start, measure(), args.items),
        "drained": count,
        "drain_cpu_us_task": (loop.drain_cpu_ns - drain_cpu) / count / 1e3,
    }


async def main(args):
    """Run the workload selected by the arguments and return its measured metrics."""
    with executor(args.backend, args.workers) as submit:
        if args.workload in {"noop", "sleep", "crc"}:
            return await burst(args, submit)
        if args.workload == "idle":
            await asyncio.sleep(0.2)
            start = measure()
            await asyncio.sleep(args.seconds)
            return summarize(start, measure(), 0)
        if args.workload == "serial":
            return await serial(args, submit)
        if args.workload == "delivery":
            return await delivery(args, submit)
        return await paced(args, submit)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--backend", choices=("paiot", "stdlib", "aiomisc", "poll"), default="paiot")
    workloads = ("noop", "sleep", "crc", "idle", "paced", "serial", "delivery")
    parser.add_argument("--workload", choices=workloads, required=True)
    parser.add_argument("--loop", choices=("asyncio", "uvloop"), default="asyncio")
    parser.add_argument("--workers", type=int, default=100)
    parser.add_argument("--fps", type=int, default=25)
    parser.add_argument("--seconds", type=float, default=4)
    parser.add_argument("--warmup", type=float, default=1)
    parser.add_argument("--items", type=int, default=20000)
    args = parser.parse_args()
    factory = None
    if args.workload == "delivery":
        if args.loop != "asyncio" or args.backend != "paiot":
            parser.error("delivery requires asyncio and the paiot eventfd backend")
        factory = MeasuredLoop
    elif args.loop == "uvloop":
        import uvloop

        factory = uvloop.new_event_loop
    print(json.dumps({**vars(args), **asyncio.run(main(args), loop_factory=factory)}, sort_keys=True))
