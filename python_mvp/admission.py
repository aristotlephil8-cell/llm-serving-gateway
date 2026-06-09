import asyncio
import math
import os
import time
from collections import deque
from dataclasses import dataclass


SAMPLE_WINDOW_SIZE = 10_000
DEFAULT_MAX_CONCURRENCY = 8
DEFAULT_MAX_QUEUE_SIZE = 64


class QueueOverloadedError(Exception):
    """Raised when admitted + waiting requests reach the configured capacity."""


@dataclass
class AdmissionSlot:
    controller: "AdmissionController"
    queue_wait_ms: float
    _released: bool = False

    async def release(self) -> None:
        if self._released:
            return
        self._released = True
        await self.controller.release()


class AdmissionController:
    def __init__(self, *, max_concurrency: int, max_queue_size: int) -> None:
        if max_concurrency < 1:
            raise ValueError("max_concurrency must be >= 1")
        if max_queue_size < max_concurrency:
            raise ValueError("max_queue_size must be >= max_concurrency")

        self.max_concurrency = max_concurrency
        self.max_queue_size = max_queue_size
        self._semaphore = asyncio.Semaphore(max_concurrency)
        self._lock = asyncio.Lock()
        self._queue_size = 0
        self._queue_rejected_count = 0
        self._queue_wait_ms_samples: deque[float] = deque(maxlen=SAMPLE_WINDOW_SIZE)

    async def acquire(self) -> AdmissionSlot:
        async with self._lock:
            if self._queue_size >= self.max_queue_size:
                self._queue_rejected_count += 1
                raise QueueOverloadedError("queue_overloaded")
            self._queue_size += 1

        wait_start = time.perf_counter()
        try:
            await self._semaphore.acquire()
        except BaseException:
            await self._decrease_queue_size()
            raise

        queue_wait_ms = (time.perf_counter() - wait_start) * 1000
        async with self._lock:
            self._queue_wait_ms_samples.append(queue_wait_ms)
        return AdmissionSlot(controller=self, queue_wait_ms=queue_wait_ms)

    async def release(self) -> None:
        self._semaphore.release()
        await self._decrease_queue_size()

    async def snapshot(self) -> dict[str, float | int]:
        async with self._lock:
            return {
                "queue_size": self._queue_size,
                "queue_rejected_count": self._queue_rejected_count,
                "queue_wait_ms_avg": _average(self._queue_wait_ms_samples),
                "queue_wait_ms_p99": _percentile(self._queue_wait_ms_samples, 0.99),
                "max_concurrency": self.max_concurrency,
                "max_queue_size": self.max_queue_size,
            }

    async def _decrease_queue_size(self) -> None:
        async with self._lock:
            self._queue_size = max(0, self._queue_size - 1)


def load_admission_controller_from_env() -> AdmissionController:
    max_concurrency = int(
        os.getenv("LLM_GATEWAY_MAX_CONCURRENCY", str(DEFAULT_MAX_CONCURRENCY))
    )
    max_queue_size = int(
        os.getenv("LLM_GATEWAY_MAX_QUEUE_SIZE", str(DEFAULT_MAX_QUEUE_SIZE))
    )
    return AdmissionController(
        max_concurrency=max_concurrency,
        max_queue_size=max_queue_size,
    )


def _average(samples: deque[float]) -> float:
    if not samples:
        return 0.0
    return sum(samples) / len(samples)


def _percentile(samples: deque[float], percentile: float) -> float:
    if not samples:
        return 0.0
    sorted_samples = sorted(samples)
    index = max(0, math.ceil(percentile * len(sorted_samples)) - 1)
    return sorted_samples[index]
