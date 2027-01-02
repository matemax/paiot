"""Run each case in a fresh process, shuffling case order within a repetition."""
import argparse
import json
import os
from pathlib import Path
import random
import subprocess
import sys

BENCH = Path(__file__).with_name("benchmark.py")
PAIOT = ("baseline", "wake", "reuse", "call")


def cases(suite):
    """Yield the configurations selected by the suite name."""
    if suite == "micro":
        for loop in ("asyncio", "uvloop"):
            for workload in ("noop", "sleep"):
                for variant in (*PAIOT, "stdlib", "aiomisc"):
                    yield variant, loop, workload, 32
        yield "baseline", "asyncio", "idle", 100
        yield "poll", "asyncio", "idle", 100
    elif suite == "gil":
        for variant in (*PAIOT, "stdlib", "aiomisc"):
            yield variant, "asyncio", "crc", 32
        for variant in ("baseline", "wake", "call", "stdlib"):
            yield variant, "asyncio", "crc", 100
    elif suite == "paced":
        for variant in (*PAIOT, "stdlib", "aiomisc", "poll"):
            yield variant, "asyncio", "paced", 100
    elif suite == "serial":
        for variant in ("baseline", "wake", "call", "stdlib", "aiomisc"):
            yield variant, "asyncio", "serial", 1
    elif suite == "delivery":
        for variant in PAIOT:
            yield variant, "asyncio", "delivery", 8


def run(args):
    """Run and print all cases selected by the command-line arguments."""
    rng = random.Random(args.seed)
    order = list(cases(args.suite))
    completed = set()
    if args.resume is not None:
        for line in args.resume.read_text().splitlines():
            row = json.loads(line)
            completed.add((row["repeat"], row["variant"], row["loop"], row["workload"], row["workers"]))
    for repeat in range(args.repeats):
        rng.shuffle(order)
        for variant, loop, workload, workers in order:
            if (repeat, variant, loop, workload, workers) in completed:
                continue
            package = variant if variant in PAIOT else "baseline"
            backend = "paiot" if variant in PAIOT else variant
            env = dict(os.environ, PYTHONPATH=str((args.packages / package).resolve()))
            result = subprocess.run(
                [
                    sys.executable, str(BENCH), "--backend", backend,
                    "--loop", loop, "--workload", workload, "--workers", str(workers),
                    "--seconds", str(args.seconds), "--items", str(5000 if workload == "serial" else 20000),
                ],
                env=env, capture_output=True, text=True, timeout=100, check=True,
            )
            print(json.dumps({"repeat": repeat, "variant": variant, **json.loads(result.stdout)}), flush=True)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("suite", choices=("micro", "gil", "paced", "serial", "delivery"))
    parser.add_argument("--packages", type=Path, default=Path("packages"))
    parser.add_argument("--repeats", type=int, default=5)
    parser.add_argument("--seconds", type=float, default=4)
    parser.add_argument("--resume", type=Path)
    parser.add_argument("--seed", type=int, default=321)
    try:
        run(parser.parse_args())
    except subprocess.CalledProcessError as error:
        print(error.stderr, file=sys.stderr)
        raise
