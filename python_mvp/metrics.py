import asyncio
import math
import time
from collections import deque
from typing import Iterable


SAMPLE_WINDOW_SIZE = 10_000


class MetricsStore:
    def __init__(self) -> None:
        self._lock = asyncio.Lock()
        self._service_start_time = time.perf_counter()
        self._request_count = 0
        self._success_count = 0
        self._error_count = 0
        self._active_requests = 0
        self._cancelled_count = 0
        self._rate_limited_count = 0
        self._queue_timeout_count = 0
        self._backend_timeout_count = 0
        self._stream_idle_timeout_count = 0
        self._route_request_count = 0
        self._route_error_count = 0
        self._route_failover_count = 0
        self._stream_request_count = 0
        self._non_stream_request_count = 0
        self._tokens_total = 0
        self._latency_ms_samples: deque[float] = deque(maxlen=SAMPLE_WINDOW_SIZE)
        self._ttft_ms_samples: deque[float] = deque(maxlen=SAMPLE_WINDOW_SIZE)
        self._tpot_ms_samples: deque[float] = deque(maxlen=SAMPLE_WINDOW_SIZE)
        self._single_request_tps_samples: deque[float] = deque(
            maxlen=SAMPLE_WINDOW_SIZE
        )

    async def request_started(self, *, stream: bool) -> None:
        async with self._lock:
            self._request_count += 1
            self._active_requests += 1
            if stream:
                self._stream_request_count += 1
            else:
                self._non_stream_request_count += 1

    async def rate_limited(self) -> None:
        async with self._lock:
            self._rate_limited_count += 1

    async def queue_timeout(self) -> None:
        async with self._lock:
            self._queue_timeout_count += 1

    async def route_requested(self) -> None:
        async with self._lock:
            self._route_request_count += 1

    async def route_error(self) -> None:
        async with self._lock:
            self._route_error_count += 1

    async def route_failover(self) -> None:
        async with self._lock:
            self._route_failover_count += 1

    async def finish_backend_timeout(self, *, latency_ms: float) -> None:
        async with self._lock:
            self._backend_timeout_count += 1
            self._active_requests = max(0, self._active_requests - 1)
            self._latency_ms_samples.append(latency_ms)

    async def finish_stream_idle_timeout(
        self,
        *,
        latency_ms: float,
        output_tokens: int,
        tokens_per_second_single_request: float,
        ttft_ms: float | None = None,
        tpot_ms_samples: Iterable[float] = (),
    ) -> None:
        async with self._lock:
            self._stream_idle_timeout_count += 1
            self._finish_request_locked(
                latency_ms=latency_ms,
                output_tokens=output_tokens,
                tokens_per_second_single_request=tokens_per_second_single_request,
                ttft_ms=ttft_ms,
                tpot_ms_samples=tpot_ms_samples,
            )

    async def finish_success(
        self,
        *,
        latency_ms: float,
        output_tokens: int,
        tokens_per_second_single_request: float,
        ttft_ms: float | None = None,
        tpot_ms_samples: Iterable[float] = (),
    ) -> None:
        async with self._lock:
            self._success_count += 1
            self._finish_request_locked(
                latency_ms=latency_ms,
                output_tokens=output_tokens,
                tokens_per_second_single_request=tokens_per_second_single_request,
                ttft_ms=ttft_ms,
                tpot_ms_samples=tpot_ms_samples,
            )

    async def finish_error(self, *, latency_ms: float) -> None:
        async with self._lock:
            self._error_count += 1
            self._active_requests = max(0, self._active_requests - 1)
            self._latency_ms_samples.append(latency_ms)

    async def finish_cancelled(
        self,
        *,
        latency_ms: float,
        output_tokens: int,
        tokens_per_second_single_request: float,
        ttft_ms: float | None = None,
        tpot_ms_samples: Iterable[float] = (),
    ) -> None:
        async with self._lock:
            self._cancelled_count += 1
            self._finish_request_locked(
                latency_ms=latency_ms,
                output_tokens=output_tokens,
                tokens_per_second_single_request=tokens_per_second_single_request,
                ttft_ms=ttft_ms,
                tpot_ms_samples=tpot_ms_samples,
            )

    async def snapshot(self) -> dict[str, float | int]:
        async with self._lock:
            elapsed_seconds = max(time.perf_counter() - self._service_start_time, 1e-9)
            return {
                "request_count": self._request_count,
                "success_count": self._success_count,
                "error_count": self._error_count,
                "active_requests": self._active_requests,
                "cancelled_count": self._cancelled_count,
                "rate_limited_count": self._rate_limited_count,
                "queue_timeout_count": self._queue_timeout_count,
                "backend_timeout_count": self._backend_timeout_count,
                "stream_idle_timeout_count": self._stream_idle_timeout_count,
                "route_request_count": self._route_request_count,
                "route_error_count": self._route_error_count,
                "route_failover_count": self._route_failover_count,
                "avg_latency_ms": _average(self._latency_ms_samples),
                "p99_latency_ms": _percentile(self._latency_ms_samples, 0.99),
                "stream_request_count": self._stream_request_count,
                "non_stream_request_count": self._non_stream_request_count,
                "tokens_total": self._tokens_total,
                "avg_ttft_ms": _average(self._ttft_ms_samples),
                "p99_ttft_ms": _percentile(self._ttft_ms_samples, 0.99),
                "avg_tpot_ms": _average(self._tpot_ms_samples),
                "p99_tpot_ms": _percentile(self._tpot_ms_samples, 0.99),
                "tokens_per_second_service_aggregate": (
                    self._tokens_total / elapsed_seconds
                ),
                "tokens_per_second_single_request_avg": _average(
                    self._single_request_tps_samples
                ),
                "sample_window_size": SAMPLE_WINDOW_SIZE,
            }

    def _finish_request_locked(
        self,
        *,
        latency_ms: float,
        output_tokens: int,
        tokens_per_second_single_request: float,
        ttft_ms: float | None,
        tpot_ms_samples: Iterable[float],
    ) -> None:
        self._active_requests = max(0, self._active_requests - 1)
        self._tokens_total += output_tokens
        self._latency_ms_samples.append(latency_ms)
        self._single_request_tps_samples.append(tokens_per_second_single_request)
        if ttft_ms is not None:
            self._ttft_ms_samples.append(ttft_ms)
        self._tpot_ms_samples.extend(tpot_ms_samples)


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
