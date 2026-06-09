import argparse
import asyncio
import json
import math
import time
from datetime import UTC, datetime
from pathlib import Path

import httpx


DEFAULT_URL = "http://127.0.0.1:8000/v1/chat/completions"


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Benchmark stream=false requests.")
    parser.add_argument("--url", default=DEFAULT_URL)
    parser.add_argument("--concurrency", type=int, default=8)
    parser.add_argument("--requests", type=int, default=100)
    parser.add_argument("--model", default="mock-fast")
    parser.add_argument("--max-tokens", type=int, default=32)
    parser.add_argument("--output", default="")
    return parser.parse_args()


async def run_one(
    client: httpx.AsyncClient,
    url: str,
    model: str,
    max_tokens: int,
) -> tuple[bool, float, str | None]:
    payload = {
        "model": model,
        "messages": [{"role": "user", "content": "hello"}],
        "stream": False,
        "max_tokens": max_tokens,
    }
    start = time.perf_counter()
    try:
        response = await client.post(url, json=payload)
        latency_ms = (time.perf_counter() - start) * 1000
        if response.status_code != 200:
            return False, latency_ms, f"status={response.status_code}"
        response.json()
        return True, latency_ms, None
    except Exception as exc:
        latency_ms = (time.perf_counter() - start) * 1000
        return False, latency_ms, str(exc)


async def worker(
    queue: asyncio.Queue[int],
    client: httpx.AsyncClient,
    args: argparse.Namespace,
    latencies_ms: list[float],
    errors: list[str],
) -> None:
    while True:
        try:
            queue.get_nowait()
        except asyncio.QueueEmpty:
            return

        ok, latency_ms, error = await run_one(
            client,
            args.url,
            args.model,
            args.max_tokens,
        )
        if ok:
            latencies_ms.append(latency_ms)
        elif error:
            errors.append(error)
        queue.task_done()


async def run_benchmark(args: argparse.Namespace) -> dict:
    if args.concurrency < 1:
        raise ValueError("--concurrency must be >= 1")
    if args.requests < 1:
        raise ValueError("--requests must be >= 1")

    queue: asyncio.Queue[int] = asyncio.Queue()
    for index in range(args.requests):
        queue.put_nowait(index)

    latencies_ms: list[float] = []
    errors: list[str] = []
    timeout = httpx.Timeout(60.0)
    started_at = time.perf_counter()
    async with httpx.AsyncClient(timeout=timeout) as client:
        workers = [
            asyncio.create_task(worker(queue, client, args, latencies_ms, errors))
            for _ in range(args.concurrency)
        ]
        await asyncio.gather(*workers)
    elapsed_seconds = time.perf_counter() - started_at

    success_count = len(latencies_ms)
    error_count = len(errors)
    return {
        "benchmark": "non_stream",
        "generated_at": datetime.now(UTC).isoformat(),
        "config": {
            "url": args.url,
            "concurrency": args.concurrency,
            "requests": args.requests,
            "model": args.model,
            "max_tokens": args.max_tokens,
        },
        "summary": {
            "total_requests": args.requests,
            "success_count": success_count,
            "error_count": error_count,
            "qps": args.requests / elapsed_seconds if elapsed_seconds > 0 else 0.0,
            "avg_latency_ms": average(latencies_ms),
            "p50_latency_ms": percentile(latencies_ms, 50),
            "p90_latency_ms": percentile(latencies_ms, 90),
            "p99_latency_ms": percentile(latencies_ms, 99),
            "elapsed_seconds": elapsed_seconds,
        },
        "errors_sample": errors[:10],
    }


def average(values: list[float]) -> float:
    return sum(values) / len(values) if values else 0.0


def percentile(values: list[float], percent: int) -> float:
    if not values:
        return 0.0
    ordered = sorted(values)
    index = max(0, math.ceil((percent / 100) * len(ordered)) - 1)
    return ordered[index]


def output_path(raw_output: str, benchmark_name: str) -> Path:
    if raw_output:
        return Path(raw_output)
    timestamp = datetime.now(UTC).strftime("%Y%m%d_%H%M%S")
    return Path(__file__).resolve().parent / "results" / f"{benchmark_name}_{timestamp}.json"


def write_json(path: Path, data: dict) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(data, indent=2, ensure_ascii=False), encoding="utf-8")


def main() -> None:
    args = parse_args()
    result = asyncio.run(run_benchmark(args))
    path = output_path(args.output, "non_stream")
    write_json(path, result)
    print(json.dumps(result, indent=2, ensure_ascii=False))
    print(f"result_file={path}")


if __name__ == "__main__":
    main()
