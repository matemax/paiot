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

## Development

Install a Rust toolchain (Rust 1.85 or newer) and uv.

```sh
uv sync
uv run python -m unittest discover -s tests -v
uv build --wheel
```

The stable-ABI wheel can be installed on CPython 3.12–3.15 on the platform it was built for.
