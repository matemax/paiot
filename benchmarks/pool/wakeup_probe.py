"""Measure calls sent one at a time after a pause long enough for workers to park."""

import argparse
import asyncio
import json
from pathlib import Path
import resource
import statistics
import threading
import time
import zlib

from paiot import AIOTPool


def sleeping_workers():
    """Count total and sleeping Paiot worker threads via procfs."""
    workers = []
    for task in Path("/proc/self/task").iterdir():
        if (task / "comm").read_text().startswith("paiot-"):
            state, = (line for line in (task / "status").read_text().splitlines()
                      if line.startswith("State:"))
            workers.append(state.split()[1])
    return len(workers), workers.count("S")


async def bench(workers, items, gap):
    """Measure sparse submissions at the requested gap and return latency metrics."""
    payload = bytes(64 * 1024)
    measure = time.perf_counter_ns

    def call():
        """Return a CRC call's start and end timestamps and native thread ID."""
        entered = measure()
        zlib.crc32(payload)
        return entered, measure(), threading.get_native_id()

    with AIOTPool(workers) as pool:
        await pool.run(call)
        await asyncio.sleep(0.01)
        total_workers, asleep = sleeping_workers()
        workers_used = set()
        start_delays = []
        end_delays = []
        before = resource.getrusage(resource.RUSAGE_SELF)
        for _ in range(items):
            if gap:
                await asyncio.sleep(gap)
            submitted = measure()
            entered, completed, worker = await pool.run(call)
            delivered = measure()
            workers_used.add(worker)
            start_delays.append((entered - submitted) / 1000)
            end_delays.append((delivered - completed) / 1000)
        after = resource.getrusage(resource.RUSAGE_SELF)

    def p99(delays):
        """Return the 99th percentile of the supplied latency samples."""
        return sorted(delays)[(len(delays) - 1) * 99 // 100]

    return {
        "items": items,
        "workers": workers,
        "asleep_before_run": asleep,
        "threads_before_run": total_workers,
        "workers_used": len(workers_used),
        "cpu_us_item": ((after.ru_utime + after.ru_stime)
                        - (before.ru_utime + before.ru_stime)) * 1e6 / items,
        "voluntary_switches_item": (after.ru_nvcsw - before.ru_nvcsw) / items,
        "p50_start_us": statistics.median(start_delays),
        "p99_start_us": p99(start_delays),
        "p50_us": statistics.median(end_delays),
        "p99_us": p99(end_delays),
    }


async def queued(items):
    """Measure gaps between adjoining calls with one worker and a ready backlog."""
    payload = bytes(64 * 1024)
    gate = threading.Event()
    measure = time.perf_counter_ns

    def call():
        """Return a CRC call's start and end timestamps."""
        entered = measure()
        zlib.crc32(payload)
        return entered, measure()

    with AIOTPool(1) as pool:
        barrier = pool.run(gate.wait)
        pending = [pool.run(call) for _ in range(items)]
        gate.set()
        records = await asyncio.gather(barrier, *pending)
    gaps = sorted(
        (current[0] - previous[1]) / 1000
        for previous, current in zip(records[1:], records[2:])
    )
    return {
        "items": items,
        "workers": 1,
        "p50_next_job_us": statistics.median(gaps),
        "p99_next_job_us": gaps[(len(gaps) - 1) * 99 // 100],
    }


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--workers", type=int, default=100)
    parser.add_argument("--items", type=int, default=500)
    parser.add_argument("--gap-ms", type=float, default=1)
    parser.add_argument("--queued", action="store_true")
    args = parser.parse_args()
    if args.queued:
        print(json.dumps(asyncio.run(queued(args.items))))
    else:
        print(json.dumps(asyncio.run(bench(args.workers, args.items, args.gap_ms / 1000))))
