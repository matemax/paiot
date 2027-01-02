"""Run focused wakeup, ready-queue, and callback registration probes."""

import json
import os
from pathlib import Path
import random
import subprocess
import sys

HERE = Path(__file__).resolve().parent
CASES = (
    ("current", "callback_registration.py", []),
    ("inline", "callback_registration.py", []),
    ("context", "callback_registration.py", []),
    ("current", "wakeup_probe.py", ["--queued", "--items", "10000"]),
    ("worker", "wakeup_probe.py", ["--queued", "--items", "10000"]),
    ("current", "wakeup_probe.py", ["--workers", "1"]),
    ("current", "wakeup_probe.py", ["--workers", "100"]),
    ("parking", "wakeup_probe.py", ["--workers", "100"]),
    ("lifo", "wakeup_probe.py", ["--workers", "100"]),
)


def run():
    """Execute the diagnostic cases and print their JSONL results."""
    rng = random.Random(1394)
    for repeat in range(3):
        cases = list(CASES)
        rng.shuffle(cases)
        for variant, name, args in cases:
            package = "final" if variant == "current" else "next-" + variant
            env = dict(os.environ, PYTHONPATH=str(Path("packages", package).resolve()))
            result = subprocess.run(
                [sys.executable, str(HERE / name), *args],
                env=env, text=True, capture_output=True, check=True, timeout=100,
            )
            for line in result.stdout.splitlines():
                print(json.dumps({
                    **json.loads(line), "run": repeat, "variant": variant,
                    "experiment": name.removesuffix(".py"),
                }), flush=True)


if __name__ == "__main__":
    run()
