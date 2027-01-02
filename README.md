# paiot

Asynchronous tools for Python. Supports CPython 3.12–3.15 with the GIL.

## AIOTPool

Use `AIOTPool` to run a blocking Python callable on a Rust worker thread while the event loop
serves other tasks. It requires a running asyncio-compatible loop, such as asyncio or uvloop.
`pool.run(func, *args)` submits work immediately and returns an awaitable for the result.

```python
import asyncio
from time import sleep

from paiot import AIOTPool


async def main():
    """Run a blocking sleep on a worker and await its completion."""
    with AIOTPool(8) as pool:
        await pool.run(sleep, 0.001)


asyncio.run(main())
```

`await pool.run_many(func, items)` applies `func(item)` to each item and returns a list in input order.
One worker consumes the iterable and runs the whole batch. Independent batches can run on different workers.
For example, `await pool.run_many(abs, [-3, -1, 2])` returns `[3, 1, 2]`.
An empty iterable returns `[]`. A failure in iteration or in a call stops the batch and propagates through `await`.
As with `run`, `StopIteration` raised by the callable becomes a `RuntimeError` with the original error as its cause.
Cancellation skips a queued batch, and a batch that has already started can finish on the worker.

- Linux and FreeBSD 13+ default to `eventfd`, which wakes the loop when a batch of results is ready.
- Windows and macOS default to `poll`, which drains completions with one asyncio timer per pool.
  Set `poll_interval` in seconds (default 0.001). Zero checks on each event-loop turn.
  Pass `wakeup="poll"` to select this mode on any platform.
- Exceptions propagate through `await`. `shutdown(cancel_futures=True)` cancels queued jobs and
  waits for running jobs. A context manager joins all workers on exit.

### Benchmark

Median tasks per second over three runs on Linux with CPython 3.12.16 and uvloop 0.24.0.
Each run used 32 workers and 20,000 `time.sleep(0.001)` calls in batches of 1,024.

| Backend | asyncio | uvloop |
|---|---:|---:|
| Standard `run_in_executor` | 21,775 | 22,453 |
| `AIOTPool` with `eventfd` | 27,812 | 27,942 |
| `AIOTPool` with `poll` at 1 ms | 25,982 | 26,720 |

See the [AIOTPool experiments](benchmarks/pool/README.md) for reproduction instructions and raw measurements.

## AIOTQueue

`AIOTQueue(maxsize=0)` is a Rust-backed FIFO for a single asyncio event loop. A positive
`maxsize` applies backpressure to producers. The queue supports immediate operations,
`task_done()`, `join()`, and graceful or immediate shutdown.

`await queue.get_many(n)` waits for one item, then returns up to `n` ready items in FIFO
order. A partial batch returns immediately. Call `task_done()` for each processed item.

```python
from paiot import AIOTQueue


async def read_batch(queue: AIOTQueue[int]) -> list[int]:
    """Wait for at least one ready item and read up to 32."""
    return await queue.get_many(32)
```

Median items per second on CPython 3.12.16 and the standard asyncio loop:

| Workload | asyncio.Queue | AIOTQueue |
|---|---:|---:|
| `put_nowait` + `get_nowait` + `task_done` | 2.57 M | 11.07 M |
| Immediate `await put` + `await get` + `task_done` | 1.66 M | 3.80 M |
| Four producers and consumers, capacity 64 | 1.26 M | 2.25 M |
| Four producers and consumers, capacity 1 | 183 k | 173 k |
| Drain in batches of 32 | 7.26 M | 104.83 M |

The batch baseline waits once per batch and collects the remaining items with `get_nowait()`.

## Development

Install a Rust toolchain (Rust 1.85 or newer) and uv.

```sh
uv sync
uv run python -m unittest discover -s tests -v
uv build --wheel
```

The stable-ABI wheel can be installed on CPython 3.12–3.15 on the platform it was built for.
