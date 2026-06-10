import argparse
import asyncio
import json
import time
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import httpx

from bench_non_stream import average, percentile, write_json


DEFAULT_BASE_URL = "http://127.0.0.1:8000"


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Run mock-error failover benchmark.")
    parser.add_argument("--base-url", default=DEFAULT_BASE_URL)
    parser.add_argument("--max-attempts", type=int, default=30)
    parser.add_argument("--max-tokens", type=int, default=8)
    parser.add_argument("--output", default="")
    return parser.parse_args()


async def main_async(args: argparse.Namespace) -> dict:
    url = f"{args.base_url.rstrip('/')}/v1/chat/completions"
    metrics_url = f"{args.base_url.rstrip('/')}/metrics"
    payload = {
        "model": "mock-error",
        "messages": [{"role": "user", "content": "fallback"}],
        "stream": False,
        "max_tokens": args.max_tokens,
    }
    attempts: list[dict[str, Any]] = []
    latencies_ms: list[float] = []
    started_at = time.perf_counter()

    async with httpx.AsyncClient(timeout=30.0) as client:
        metrics_before = await _get_json(client, metrics_url)
        before_failover = int(metrics_before.get("route_failover_count", 0))
        for attempt in range(1, args.max_attempts + 1):
            request_start = time.perf_counter()
            response = await client.post(url, json=payload)
            latency_ms = (time.perf_counter() - request_start) * 1000
            latencies_ms.append(latency_ms)
            body = _safe_json(response)
            item = {
                "attempt": attempt,
                "status_code": response.status_code,
                "model": body.get("model") if isinstance(body, dict) else None,
                "fallback_used": (
                    body.get("metrics", {}).get("fallback_used")
                    if isinstance(body, dict)
                    else None
                ),
                "latency_ms": latency_ms,
            }
            attempts.append(item)
            if item["fallback_used"] is True:
                break
        metrics_after = await _get_json(client, metrics_url)

    elapsed_seconds = time.perf_counter() - started_at
    status_counts = _count_statuses(attempts)
    return {
        "benchmark": "failover_suite",
        "generated_at": datetime.now(UTC).isoformat(),
        "note": "mock-error 随机失败；未运行时请写待运行。",
        "config": {
            "base_url": args.base_url,
            "max_attempts": args.max_attempts,
            "model": "mock-error",
            "max_tokens": args.max_tokens,
            "stream": False,
        },
        "summary": {
            "total_requests": len(attempts),
            "status_2xx": status_counts["2xx"],
            "status_429": status_counts["429"],
            "status_503": status_counts["503"],
            "status_504": status_counts["504"],
            "sse_error_count": 0,
            "avg_latency_ms": average(latencies_ms),
            "p99_latency_ms": percentile(latencies_ms, 99),
            "avg_ttft_ms": 0.0,
            "p99_ttft_ms": 0.0,
            "avg_tpot_ms": 0.0,
            "p99_tpot_ms": 0.0,
            "tokens_per_second": 0.0,
            "route_failover_delta": int(metrics_after.get("route_failover_count", 0))
            - before_failover,
            "elapsed_seconds": elapsed_seconds,
        },
        "attempts": attempts[:20],
        "metrics_before": metrics_before,
        "metrics_after": metrics_after,
    }


async def _get_json(client: httpx.AsyncClient, url: str) -> dict:
    response = await client.get(url)
    response.raise_for_status()
    return response.json()


def _safe_json(response: httpx.Response) -> Any:
    try:
        return response.json()
    except json.JSONDecodeError:
        return response.text[:200]


def _count_statuses(items: list[dict[str, Any]]) -> dict[str, int]:
    counts = {"2xx": 0, "429": 0, "503": 0, "504": 0}
    for item in items:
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


def output_path(raw_output: str) -> Path:
    if raw_output:
        return Path(raw_output)
    timestamp = datetime.now(UTC).strftime("%Y%m%d_%H%M%S")
    return Path(__file__).resolve().parent / "results" / f"failover_{timestamp}.json"


def main() -> None:
    args = parse_args()
    result = asyncio.run(main_async(args))
    path = output_path(args.output)
    write_json(path, result)
    print(json.dumps(result, indent=2, ensure_ascii=False))
    print(f"result_file={path}")


if __name__ == "__main__":
    main()
