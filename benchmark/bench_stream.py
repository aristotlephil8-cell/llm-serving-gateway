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
    parser = argparse.ArgumentParser(description="Benchmark stream=true SSE requests.")
    parser.add_argument("--url", default=DEFAULT_URL)
    parser.add_argument("--concurrency", type=int, default=8)
    parser.add_argument("--requests", type=int, default=100)
    parser.add_argument("--model", default="mock-slow")
    parser.add_argument("--max-tokens", type=int, default=32)
    parser.add_argument("--output", default="")
    return parser.parse_args()


async def run_one(
    client: httpx.AsyncClient,
    url: str,
    model: str,
    max_tokens: int,
) -> tuple[bool, dict, str | None]:
    payload = {
        "model": model,
        "messages": [{"role": "user", "content": "hello"}],
        "stream": True,
        "max_tokens": max_tokens,
    }
    request_start = time.perf_counter()
    first_token_time: float | None = None
    previous_token_time: float | None = None
    tpot_ms: list[float] = []
    output_tokens = 0
    saw_done = False

    try:
        async with client.stream("POST", url, json=payload) as response:
            if response.status_code != 200:
                body = await response.aread()
                return False, {}, f"status={response.status_code}, body={body[:200]!r}"

            async for line in response.aiter_lines():
                if not line.startswith("data: "):
                    continue
                raw_data = line.removeprefix("data: ").strip()
                if raw_data == "[DONE]":
                    saw_done = True
                    break

                token = extract_token(raw_data)
                if token is None:
                    continue

                now = time.perf_counter()
                if output_tokens == 0:
                    first_token_time = now
                elif previous_token_time is not None:
                    tpot_ms.append((now - previous_token_time) * 1000)
                previous_token_time = now
                output_tokens += 1

        if not saw_done:
            return False, {}, "stream ended without [DONE]"
        if first_token_time is None:
            return False, {}, "stream ended without token"

        total_latency_seconds = time.perf_counter() - request_start
        return True, {
            "ttft_ms": (first_token_time - request_start) * 1000,
            "tpot_ms": tpot_ms,
            "output_tokens": output_tokens,
            "latency_seconds": total_latency_seconds,
        }, None
    except Exception as exc:
        return False, {}, str(exc)


def extract_token(raw_data: str) -> str | None:
    try:
        payload = json.loads(raw_data)
    except json.JSONDecodeError:
        return None
    choices = payload.get("choices") or []
    if not choices:
        return None
    delta = choices[0].get("delta") or {}
    token = delta.get("content")
    if not token:
        return None
    return token


async def worker(
    queue: asyncio.Queue[int],
    client: httpx.AsyncClient,
    args: argparse.Namespace,
    successful_streams: list[dict],
    errors: list[str],
) -> None:
    while True:
        try:
            queue.get_nowait()
        except asyncio.QueueEmpty:
            return

        ok, stats, error = await run_one(
            client,
            args.url,
            args.model,
            args.max_tokens,
        )
        if ok:
            successful_streams.append(stats)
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

    successful_streams: list[dict] = []
    errors: list[str] = []
    timeout = httpx.Timeout(120.0)
    started_at = time.perf_counter()
    async with httpx.AsyncClient(timeout=timeout) as client:
        workers = [
            asyncio.create_task(worker(queue, client, args, successful_streams, errors))
            for _ in range(args.concurrency)
        ]
        await asyncio.gather(*workers)
    elapsed_seconds = time.perf_counter() - started_at

    ttft_values = [item["ttft_ms"] for item in successful_streams]
    tpot_values = [
        tpot
        for item in successful_streams
        for tpot in item["tpot_ms"]
    ]
    total_tokens = sum(item["output_tokens"] for item in successful_streams)

    return {
        "benchmark": "stream",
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
            "success_count": len(successful_streams),
            "error_count": len(errors),
            "avg_ttft_ms": average(ttft_values),
            "p50_ttft_ms": percentile(ttft_values, 50),
            "p90_ttft_ms": percentile(ttft_values, 90),
            "p99_ttft_ms": percentile(ttft_values, 99),
            "avg_tpot_ms": average(tpot_values),
            "p99_tpot_ms": percentile(tpot_values, 99),
            "tokens_per_second": total_tokens / elapsed_seconds if elapsed_seconds > 0 else 0.0,
            "total_output_tokens": total_tokens,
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
    path = output_path(args.output, "stream")
    write_json(path, result)
    print(json.dumps(result, indent=2, ensure_ascii=False))
    print(f"result_file={path}")


if __name__ == "__main__":
    main()
