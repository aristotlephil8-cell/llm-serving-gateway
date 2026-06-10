import argparse
import asyncio
import json
import math
import time
from datetime import UTC, datetime
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import httpx


DEFAULT_URL = "http://127.0.0.1:8000/v1/chat/completions"


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Benchmark stream=false requests.")
    parser.add_argument("--url", default=DEFAULT_URL)
    parser.add_argument("--concurrency", type=int, default=8)
    parser.add_argument("--total-requests", type=int, default=None)
    parser.add_argument("--requests", type=int, default=None)
    parser.add_argument("--model", default="mock-fast")
    parser.add_argument("--max-tokens", type=int, default=32)
    parser.add_argument("--output", default="")
    return parser.parse_args()


def normalize_args(args: argparse.Namespace | SimpleNamespace) -> argparse.Namespace | SimpleNamespace:
    if getattr(args, "total_requests", None) is None:
        args.total_requests = getattr(args, "requests", None) or 100
    args.requests = args.total_requests
    return args


async def run_one(
    client: httpx.AsyncClient,
    url: str,
    model: str,
    max_tokens: int,
) -> dict[str, Any]:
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
        body = _safe_json(response)
        output_tokens = _extract_output_tokens(body)
        return {
            "status_code": response.status_code,
            "latency_ms": latency_ms,
            "output_tokens": output_tokens,
            "error": None if 200 <= response.status_code < 300 else body,
        }
    except Exception as exc:
        latency_ms = (time.perf_counter() - start) * 1000
        return {
            "status_code": 0,
            "latency_ms": latency_ms,
            "output_tokens": 0,
            "error": str(exc),
        }


async def worker(
    queue: asyncio.Queue[int],
    client: httpx.AsyncClient,
    args: argparse.Namespace | SimpleNamespace,
    results: list[dict[str, Any]],
) -> None:
    while True:
        try:
            queue.get_nowait()
        except asyncio.QueueEmpty:
            return

        results.append(
            await run_one(
                client,
                args.url,
                args.model,
                args.max_tokens,
            )
        )
        queue.task_done()


async def run_benchmark(args: argparse.Namespace | SimpleNamespace) -> dict:
    args = normalize_args(args)
    if args.concurrency < 1:
        raise ValueError("--concurrency must be >= 1")
    if args.total_requests < 1:
        raise ValueError("--total-requests must be >= 1")

    queue: asyncio.Queue[int] = asyncio.Queue()
    for index in range(args.total_requests):
        queue.put_nowait(index)

    results: list[dict[str, Any]] = []
    timeout = httpx.Timeout(60.0)
    started_at = time.perf_counter()
    async with httpx.AsyncClient(timeout=timeout) as client:
        workers = [
            asyncio.create_task(worker(queue, client, args, results))
            for _ in range(args.concurrency)
        ]
        await asyncio.gather(*workers)
    elapsed_seconds = time.perf_counter() - started_at

    return build_result(
        benchmark_name="non_stream",
        args=args,
        results=results,
        elapsed_seconds=elapsed_seconds,
    )


def build_result(
    *,
    benchmark_name: str,
    args: argparse.Namespace | SimpleNamespace,
    results: list[dict[str, Any]],
    elapsed_seconds: float,
) -> dict:
    latencies_ms = [item["latency_ms"] for item in results]
    total_tokens = sum(item["output_tokens"] for item in results)
    status_counts = count_statuses(results)
    return {
        "benchmark": benchmark_name,
        "generated_at": datetime.now(UTC).isoformat(),
        "config": {
            "url": args.url,
            "concurrency": args.concurrency,
            "total_requests": args.total_requests,
            "model": args.model,
            "max_tokens": args.max_tokens,
            "stream": False,
        },
        "summary": {
            "total_requests": args.total_requests,
            "success_count": status_counts["2xx"],
            "error_count": len(results) - status_counts["2xx"],
            "status_2xx": status_counts["2xx"],
            "status_429": status_counts["429"],
            "status_503": status_counts["503"],
            "status_504": status_counts["504"],
            "sse_error_count": 0,
            "qps": len(results) / elapsed_seconds if elapsed_seconds > 0 else 0.0,
            "avg_latency_ms": average(latencies_ms),
            "p99_latency_ms": percentile(latencies_ms, 99),
            "avg_ttft_ms": 0.0,
            "p99_ttft_ms": 0.0,
            "avg_tpot_ms": 0.0,
            "p99_tpot_ms": 0.0,
            "tokens_per_second": total_tokens / elapsed_seconds if elapsed_seconds > 0 else 0.0,
            "total_output_tokens": total_tokens,
            "elapsed_seconds": elapsed_seconds,
        },
        "errors_sample": [
            item["error"]
            for item in results
            if item["error"] is not None
        ][:10],
    }


def count_statuses(results: list[dict[str, Any]]) -> dict[str, int]:
    counts = {"2xx": 0, "429": 0, "503": 0, "504": 0}
    for item in results:
        status_code = item["status_code"]
        if 200 <= status_code < 300:
            counts["2xx"] += 1
        elif status_code == 429:
            counts["429"] += 1
        elif status_code == 503:
            counts["503"] += 1
        elif status_code == 504:
            counts["504"] += 1
    return counts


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


def _safe_json(response: httpx.Response) -> Any:
    try:
        return response.json()
    except json.JSONDecodeError:
        return response.text[:200]


def _extract_output_tokens(body: Any) -> int:
    if not isinstance(body, dict):
        return 0
    usage = body.get("usage") or {}
    if isinstance(usage, dict):
        return int(usage.get("completion_tokens") or 0)
    return 0


def main() -> None:
    args = normalize_args(parse_args())
    result = asyncio.run(run_benchmark(args))
    path = output_path(args.output, "non_stream")
    write_json(path, result)
    print(json.dumps(result, indent=2, ensure_ascii=False))
    print(f"result_file={path}")


if __name__ == "__main__":
    main()
