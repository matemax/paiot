"""Measure event-loop-thread CPU spent registering callbacks on pending futures."""

import argparse
import asyncio
import contextvars
import json
import random
import threading
import time

from paiot import AIOTPool


def ignore(_):
    """Accept a completed future without using its result."""
    pass


async def bench(repeats):
    """Measure and print callback registration CPU time for the requested repetitions."""
    cases = [False, True]
    randomizer = random.Random(183)
    explicit_context = contextvars.copy_context()
    with AIOTPool(1) as pool:
        for index in range(repeats + 1):
            randomizer.shuffle(cases)
            for explicit in cases:
                gate = threading.Event()
                blocker = pool.run(gate.wait)
                pending = [pool.run(abs, -1) for _ in range(12000)]
                try:
                    start = time.thread_time_ns()
                    if explicit:
                        for future in pending:
                            future.add_done_callback(ignore, context=explicit_context)
                    else:
                        for future in pending:
                            future.add_done_callback(ignore)
                    elapsed = time.thread_time_ns() - start
                finally:
                    gate.set()
                await asyncio.gather(blocker, *pending)
                if index:
                    print(json.dumps({
                        "repeat": index - 1, "explicit_context": explicit,
                        "registration_cpu_ns": elapsed / len(pending),
                    }), flush=True)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--repeats", type=int, default=3)
    asyncio.run(bench(parser.parse_args().repeats))
