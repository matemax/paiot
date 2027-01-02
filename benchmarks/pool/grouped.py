"""Measure amortized hand-off costs when adjacent calls can share a pool job."""

import argparse
import asyncio
from itertools import repeat as repeat_item
import json
import random
import resource
import subprocess
import sys
import time
import zlib

from paiot import AIOTPool

PAYLOAD = bytes(64 * 1024)


def crc_group(count):
    """Return count CRC results from the shared payload."""
    return [zlib.crc32(PAYLOAD) for _ in range(count)]


async def run_grouped(group_size, workers, native):
    """Measure Python or native grouping for the supplied group size and worker count."""
    with AIOTPool(workers) as pool:
        def submit_group(count):
            """Submit count CRC calls as one job and return its future."""
            if native:
                return pool.run_many(zlib.crc32, repeat_item(PAYLOAD, count))
            return pool.run(crc_group, count)

        async def batches(items):
            """Run the requested number of CRCs and verify that every result is delivered."""
            checksum_count = 0
            for offset in range(0, items, 1024):
                size = min(1024, items - offset)
                if group_size == 1:
                    results = await asyncio.gather(
                        *(pool.run(zlib.crc32, PAYLOAD) for _ in range(size))
                    )
                    checksum_count += len(results)
                else:
                    results = await asyncio.gather(*(
                        submit_group(min(group_size, size - start))
                        for start in range(0, size, group_size)
                    ))
                    checksum_count += sum(map(len, results))
            assert checksum_count == items

        await batches(2048)
        items = 20000
        before = resource.getrusage(resource.RUSAGE_SELF)
        cpu_start = time.process_time()
        start = time.perf_counter()
        await batches(items)
        seconds = time.perf_counter() - start
        cpu = time.process_time() - cpu_start
        after = resource.getrusage(resource.RUSAGE_SELF)
        return {
            "group_size": group_size,
            "workers": workers,
            "items": items,
            "items_s": items / seconds,
            "cpu_us_item": cpu * 1e6 / items,
            "voluntary_switches_item": (after.ru_nvcsw - before.ru_nvcsw) / items,
        }


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--group", type=int)
    parser.add_argument("--workers", type=int, default=32)
    parser.add_argument("--repeats", type=int, default=5)
    parser.add_argument("--native", action="store_true", help="Use AIOTPool.run_many for grouped calls")
    args = parser.parse_args()
    if args.group:
        print(json.dumps(asyncio.run(run_grouped(args.group, args.workers, args.native))))
    else:
        rng = random.Random(731)
        for repeat in range(args.repeats):
            cases = [1, 2, 4, 8]
            rng.shuffle(cases)
            for group in cases:
                command = [sys.executable, __file__, "--group", str(group), "--workers", str(args.workers)]
                if args.native:
                    command.append("--native")
                result = subprocess.run(
                    command, check=True, text=True, capture_output=True, timeout=100,
                )
                print(json.dumps({"repeat": repeat, **json.loads(result.stdout)}), flush=True)
