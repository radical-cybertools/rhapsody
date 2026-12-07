"""Telemetry example with a GPU stress task.

Starts telemetry with session.start_telemetry(), runs 10 copies of ./gpu-cuda-stress as
executable tasks on the Concurrent backend, and prints telemetry.summary(). Resource updates
come from the ConcurrentTelemetryAdapter (psutil, and nvidia-ml-py for the GPUs), and the
JSONL checkpoint goes to ./telemetry-output.

Needs an NVIDIA GPU. Compile the stress program first (see README.md), then run from this
directory:
    nvcc gpu-cuda-stress.cu -o gpu-cuda-stress
    python 00-telemetry.py

For a machine without GPUs, use viz/run_real_session.py.
"""

import json
import asyncio
import logging


import rhapsody
from rhapsody.api.session import Session
from rhapsody.api.task import ComputeTask
from rhapsody.backends import ConcurrentExecutionBackend

rhapsody.enable_logging(level=logging.DEBUG)

# ── main ───────────────────────────────────────────────────────────────────────


async def main():
    print("=" * 70)
    print("RHAPSODY Telemetry — full output demo")
    print("=" * 70)

    # 1. Build session with telemetry enabled
    backend = await ConcurrentExecutionBackend()
    session = Session(backends=[backend])

    telemetry = await session.start_telemetry(
        resource_poll_interval=0.1, checkpoint_path=f"telemetry-output"
    )

    # 3. Submit workload
    tasks = [ComputeTask(executable="./gpu-cuda-stress") for i in range(10)]

    await session.submit_tasks(tasks)

    await asyncio.gather(*tasks)

    print("=" * 70, flush=True)
    print("RHAPSODY Telemetry — Summary")
    print("=" * 70, flush=True)

    print(json.dumps(telemetry.summary(), indent=4), flush=True)

    print("=" * 70, flush=True)
    print("=" * 70, flush=True)

    await session.close()


if __name__ == "__main__":
    asyncio.run(main())
