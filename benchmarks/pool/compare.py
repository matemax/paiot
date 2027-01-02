"""Compare successive AIOTPool builds in randomized rounds."""

import argparse
import itertools
import json
import os
from pathlib import Path
import random
import subprocess
import sys

HERE = Path(__file__).resolve().parent
VARIANTS = ("current", "inline", "context", "parking", "worker", "lifo")


def package(variant):
    """Return the package directory name for a wakeup variant."""
    return "final" if variant == "current" else "next-" + variant


def run(args):
    """Run the selected workloads in fresh processes and print one row per case."""
    rng = random.Random(args.seed)
    if args.suite == "screen":
        scenarios = [("crc", 32), ("sleep", 32), ("sparse", 100), ("paced", 100)]
    else:
        scenarios = [("crc", 8), ("crc", 100), ("sleep", 100), ("sparse", 100),
                     ("paced", 100), ("serial", 1)]
    variants = args.variants
    for repeat in range(args.repeats):
        order = list(itertools.product(scenarios, variants))
        rng.shuffle(order)
        for (scenario, workers), variant in order:
            env = dict(os.environ, PYTHONPATH=str((args.packages / package(variant)).resolve()))
            if scenario == "sparse":
                command = [str(HERE / "wakeup_probe.py"), "--workers", str(workers)]
            else:
                command = [
                    str(args.benchmark), "--workload", scenario, "--workers", str(workers),
                    "--items", str(5000 if scenario == "serial" else args.items),
                    "--seconds", "2",
                ]
            result = subprocess.run(
                [sys.executable, *command], env=env, check=True, capture_output=True,
                text=True, timeout=100,
            )
            print(json.dumps({
                **json.loads(result.stdout), "workload": scenario, "variant": variant,
                "repeat": repeat, "suite": args.suite,
            }), flush=True)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("suite", choices=("screen", "confirm"))
    parser.add_argument("--variants", nargs="+", choices=VARIANTS, default=VARIANTS)
    parser.add_argument("--packages", type=Path, default=Path("packages"))
    parser.add_argument("--benchmark", type=Path, default=HERE / "benchmark.py")
    parser.add_argument("--repeats", type=int, default=5)
    parser.add_argument("--items", type=int, default=20000)
    parser.add_argument("--seed", type=int, default=732)
    try:
        run(parser.parse_args())
    except subprocess.CalledProcessError as error:
        print(error.stderr, file=sys.stderr)
        raise
