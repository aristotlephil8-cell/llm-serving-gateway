import os
from dataclasses import dataclass


DEFAULT_QUEUE_TIMEOUT_MS = 30_000
DEFAULT_BACKEND_TIMEOUT_MS = 60_000
DEFAULT_STREAM_IDLE_TIMEOUT_MS = 30_000


@dataclass(frozen=True)
class TimeoutConfig:
    queue_timeout_ms: int
    backend_timeout_ms: int
    stream_idle_timeout_ms: int

    @property
    def queue_timeout_seconds(self) -> float:
        return self.queue_timeout_ms / 1000

    @property
    def backend_timeout_seconds(self) -> float:
        return self.backend_timeout_ms / 1000

    @property
    def stream_idle_timeout_seconds(self) -> float:
        return self.stream_idle_timeout_ms / 1000


def load_timeout_config_from_env() -> TimeoutConfig:
    return TimeoutConfig(
        queue_timeout_ms=_read_positive_int(
            "LLM_GATEWAY_QUEUE_TIMEOUT_MS",
            DEFAULT_QUEUE_TIMEOUT_MS,
        ),
        backend_timeout_ms=_read_positive_int(
            "LLM_GATEWAY_BACKEND_TIMEOUT_MS",
            DEFAULT_BACKEND_TIMEOUT_MS,
        ),
        stream_idle_timeout_ms=_read_positive_int(
            "LLM_GATEWAY_STREAM_IDLE_TIMEOUT_MS",
            DEFAULT_STREAM_IDLE_TIMEOUT_MS,
        ),
    )


def _read_positive_int(name: str, default: int) -> int:
    value = int(os.getenv(name, str(default)))
    if value <= 0:
        raise ValueError(f"{name} must be > 0")
    return value
