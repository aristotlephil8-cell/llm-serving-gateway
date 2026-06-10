import asyncio
import os
import time


DEFAULT_RATE_LIMIT_CAPACITY = 100
DEFAULT_RATE_LIMIT_REFILL_RATE_PER_SECOND = 50.0


class TokenBucketRateLimiter:
    def __init__(self, *, capacity: int, refill_rate_per_second: float) -> None:
        if capacity < 1:
            raise ValueError("capacity must be >= 1")
        if refill_rate_per_second <= 0:
            raise ValueError("refill_rate_per_second must be > 0")

        self.capacity = capacity
        self.refill_rate_per_second = refill_rate_per_second
        self._tokens = float(capacity)
        self._last_refill_time = time.perf_counter()
        self._lock = asyncio.Lock()

    async def allow(self) -> bool:
        async with self._lock:
            self._refill_locked()
            if self._tokens < 1:
                return False
            self._tokens -= 1
            return True

    async def retry_after_seconds(self) -> float:
        async with self._lock:
            self._refill_locked()
            if self._tokens >= 1:
                return 0.0
            return (1 - self._tokens) / self.refill_rate_per_second

    def _refill_locked(self) -> None:
        now = time.perf_counter()
        elapsed_seconds = max(0.0, now - self._last_refill_time)
        refill_tokens = elapsed_seconds * self.refill_rate_per_second
        self._tokens = min(float(self.capacity), self._tokens + refill_tokens)
        self._last_refill_time = now


def load_rate_limiter_from_env() -> TokenBucketRateLimiter:
    capacity = int(
        os.getenv("LLM_GATEWAY_RATE_LIMIT_CAPACITY", str(DEFAULT_RATE_LIMIT_CAPACITY))
    )
    refill_rate_per_second = float(
        os.getenv(
            "LLM_GATEWAY_RATE_LIMIT_REFILL_RATE_PER_SECOND",
            str(DEFAULT_RATE_LIMIT_REFILL_RATE_PER_SECOND),
        )
    )
    return TokenBucketRateLimiter(
        capacity=capacity,
        refill_rate_per_second=refill_rate_per_second,
    )
