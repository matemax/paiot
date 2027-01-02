# AIOTPool experiments on Linux

Each patch is relative to `bd412bf`, except `context-incremental.patch`, which applies after `call.patch`.
The executor matrix compares `baseline` with `call` (vectorcall), `reuse` (completion vector reuse),
and `wake` (conditional notification of a waiting worker).

The wakeup matrix uses `call` as `current`. It compares `context` (cached `copy_context`),
`inline` (the first callback stored in the Future), `parking` (`parking_lot` for the work queue),
`worker` (up to three extra jobs before detaching), and `lifo` (last idle worker woken first).
The grouping probe measures several calls in one job, with a Python wrapper or native `run_many`.

The raw measurements under `results/` include the original runs and independent local runs.
Both used CPython 3.12.16 and release builds. The original host exposed nine AMD EPYC 9V74 virtual CPUs.
The local host exposed ten Intel Core i5-11400 virtual CPUs and used Rust 1.91.1 with the local crate mirror.
Each case runs in a fresh process. CPU time covers all threads of the benchmark process.

## Reproduce the archived variants

Run the following from the root of this repository with Rust and uv installed.

```bash
set -euo pipefail
repo=$(git rev-parse --show-toplevel)
bench="$repo/benchmarks/pool"
scratch=$(mktemp -d)
uv venv --python 3.12 "$scratch/.venv"
python="$scratch/.venv/bin/python"
uv pip install --python "$python" 'maturin==1.17.3' 'uvloop==0.24.0' 'aiomisc==18.0.59'

for variant in baseline call reuse wake context inline parking worker lifo; do
    mkdir "$scratch/$variant"
    git -C "$repo" archive bd412bf | tar -xf - -C "$scratch/$variant"
    (
        cd "$scratch/$variant"
        if [[ "$variant" != baseline ]]; then
            git apply "$bench/patches/$variant.patch"
        fi
        CARGO_TARGET_DIR="$scratch/target-$variant" "$scratch/.venv/bin/maturin" build \
            --release --locked -i "$python" -o "$scratch/wheels/$variant"
    )
done

cd "$scratch"
"$python" - <<'PY'
from pathlib import Path
from zipfile import ZipFile

executor_variants = {"baseline", "call", "reuse", "wake"}
for directory in sorted(Path("wheels").iterdir()):
    variant = directory.name
    wheel, = directory.glob("*.whl")
    package = variant if variant in executor_variants else f"next-{variant}"
    with ZipFile(wheel) as archive:
        archive.extractall(Path("packages") / package)
        if variant == "call":
            archive.extractall(Path("packages") / "final")
PY

for suite in micro gil serial paced delivery; do
    "$python" "$bench/run_matrix.py" "$suite" --seconds 2 > "executor-$suite.jsonl"
done
"$python" "$bench/summarize_executor.py" executor-*.jsonl

"$python" "$bench/compare.py" screen --repeats 3 > screen.jsonl
"$python" "$bench/compare.py" confirm --repeats 3 --variants current context worker lifo > confirm.jsonl
"$python" "$bench/diagnostics.py" > diagnostics.jsonl
PYTHONPATH="$scratch/packages/final" "$python" "$bench/grouped.py" > grouped.jsonl
"$python" "$bench/summarize.py" "$scratch"
```

To measure the current branch's native batch implementation, build and install this branch into the benchmark
environment, then run `grouped.py --native`. It compares group sizes of one, two, four and eight.

The local `run_many` comparison used 32 workers and five repetitions of 20,000 CRC32 calls on 64 KiB inputs.
Single calls reached 65,565 calls/s at 54.48 CPU µs/call. Native batches of four reached 101,134 calls/s
at 41.28 CPU µs/call. Native batches of eight reached 114,430 calls/s at 39.28 CPU µs/call.

## Workloads

- `noop`, `sleep`, and `crc` submit calls in bursts of up to 1,024 to measure throughput and CPU time.
- `paced` runs 100 sources at 25 calls per second each and tracks p99 delivery latency.
- `sparse` runs one call at a time with a 1 ms pause and measures the time until a worker enters the callable.
- `serial` measures consecutive CRC submissions to one worker. `queued` also measures the gap between ready jobs.
- `delivery` measures CPU time spent inside the asyncio `eventfd` reader with callbacks already registered.
- `callback_registration` measures registration CPU time with implicit and explicit Python contexts.
- `grouped` runs the same number of CRC operations while varying the number of calls per job.
