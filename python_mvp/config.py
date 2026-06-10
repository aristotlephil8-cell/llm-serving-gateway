import os
from dataclasses import dataclass

from python_mvp.admission import DEFAULT_MAX_CONCURRENCY, DEFAULT_MAX_QUEUE_SIZE
from python_mvp.rate_limiter import (
    DEFAULT_RATE_LIMIT_CAPACITY,
    DEFAULT_RATE_LIMIT_REFILL_RATE_PER_SECOND,
)
from python_mvp.timeouts import (
    DEFAULT_BACKEND_TIMEOUT_MS,
    DEFAULT_QUEUE_TIMEOUT_MS,
    DEFAULT_STREAM_IDLE_TIMEOUT_MS,
)


@dataclass(frozen=True)
class GatewayConfig:
    max_concurrency: int = DEFAULT_MAX_CONCURRENCY
    max_queue_size: int = DEFAULT_MAX_QUEUE_SIZE
    rate_limit_capacity: int = DEFAULT_RATE_LIMIT_CAPACITY
    rate_limit_refill_rate_per_second: float = (
        DEFAULT_RATE_LIMIT_REFILL_RATE_PER_SECOND
    )
    queue_timeout_ms: int = DEFAULT_QUEUE_TIMEOUT_MS
    backend_timeout_ms: int = DEFAULT_BACKEND_TIMEOUT_MS
    stream_idle_timeout_ms: int = DEFAULT_STREAM_IDLE_TIMEOUT_MS

    def __post_init__(self) -> None:
        if self.max_concurrency < 1:
            raise ValueError("max_concurrency must be >= 1")
        if self.max_queue_size < self.max_concurrency:
            raise ValueError("max_queue_size must be >= max_concurrency")
        if self.rate_limit_capacity < 1:
            raise ValueError("rate_limit_capacity must be >= 1")
        if self.rate_limit_refill_rate_per_second <= 0:
            raise ValueError("rate_limit_refill_rate_per_second must be > 0")
        if self.queue_timeout_ms <= 0:
            raise ValueError("queue_timeout_ms must be > 0")
        if self.backend_timeout_ms <= 0:
            raise ValueError("backend_timeout_ms must be > 0")
        if self.stream_idle_timeout_ms <= 0:
            raise ValueError("stream_idle_timeout_ms must be > 0")

    @classmethod
    def from_env(cls) -> "GatewayConfig":
        return cls(
            max_concurrency=_read_int(
                "LLM_GATEWAY_MAX_CONCURRENCY",
                DEFAULT_MAX_CONCURRENCY,
            ),
            max_queue_size=_read_int(
                "LLM_GATEWAY_MAX_QUEUE_SIZE",
                DEFAULT_MAX_QUEUE_SIZE,
            ),
            rate_limit_capacity=_read_int(
                "LLM_GATEWAY_RATE_LIMIT_CAPACITY",
                DEFAULT_RATE_LIMIT_CAPACITY,
            ),
            rate_limit_refill_rate_per_second=_read_float(
                "LLM_GATEWAY_RATE_LIMIT_REFILL_RATE_PER_SECOND",
                DEFAULT_RATE_LIMIT_REFILL_RATE_PER_SECOND,
            ),
            queue_timeout_ms=_read_int(
                "LLM_GATEWAY_QUEUE_TIMEOUT_MS",
                DEFAULT_QUEUE_TIMEOUT_MS,
            ),
            backend_timeout_ms=_read_int(
                "LLM_GATEWAY_BACKEND_TIMEOUT_MS",
                DEFAULT_BACKEND_TIMEOUT_MS,
            ),
            stream_idle_timeout_ms=_read_int(
                "LLM_GATEWAY_STREAM_IDLE_TIMEOUT_MS",
                DEFAULT_STREAM_IDLE_TIMEOUT_MS,
            ),
        )


def _read_int(name: str, default: int) -> int:
    return int(os.getenv(name, str(default)))


def _read_float(name: str, default: float) -> float:
    return float(os.getenv(name, str(default)))
