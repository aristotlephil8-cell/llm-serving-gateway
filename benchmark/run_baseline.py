import argparse
import asyncio
import json
from datetime import UTC, datetime
from pathlib import Path
from types import SimpleNamespace

from bench_non_stream import run_benchmark as run_non_stream
from bench_non_stream import write_json
from bench_stream import run_benchmark as run_stream


DEFAULT_BASE_URL = "http://127.0.0.1:8000"


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Run baseline benchmark set.")
    parser.add_argument("--base-url", default=DEFAULT_BASE_URL)
    parser.add_argument("--concurrency", type=int, default=8)
    parser.add_argument("--total-requests", type=int, default=100)
    parser.add_argument("--max-tokens", type=int, default=32)
    parser.add_argument("--output", default="")
    return parser.parse_args()


async def main_async(args: argparse.Namespace) -> dict:
    url = f"{args.base_url.rstrip('/')}/v1/chat/completions"
    scenarios = [
        (
            "mock_fast_non_stream",
            run_non_stream,
            SimpleNamespace(
                url=url,
                concurrency=args.concurrency,
                total_requests=args.total_requests,
                requests=args.total_requests,
                model="mock-fast",
                max_tokens=args.max_tokens,
            ),
        ),
        (
            "mock_fast_stream",
            run_stream,
            SimpleNamespace(
                url=url,
                concurrency=args.concurrency,
                total_requests=args.total_requests,
                requests=args.total_requests,
                model="mock-fast",
                max_tokens=args.max_tokens,
            ),
        ),
        (
            "mock_slow_stream",
            run_stream,
            SimpleNamespace(
                url=url,
                concurrency=args.concurrency,
                total_requests=args.total_requests,
                requests=args.total_requests,
                model="mock-slow",
                max_tokens=args.max_tokens,
            ),
        ),
    ]

    results = {}
    for name, runner, scenario_args in scenarios:
        results[name] = await runner(scenario_args)

    return {
        "benchmark": "baseline_suite",
        "generated_at": datetime.now(UTC).isoformat(),
        "note": "真实运行脚本后才会生成数据；未运行时请写待运行。",
        "results": results,
    }


def output_path(raw_output: str) -> Path:
    if raw_output:
        return Path(raw_output)
    timestamp = datetime.now(UTC).strftime("%Y%m%d_%H%M%S")
    return Path(__file__).resolve().parent / "results" / f"baseline_{timestamp}.json"


def main() -> None:
    args = parse_args()
    result = asyncio.run(main_async(args))
    path = output_path(args.output)
    write_json(path, result)
    print(json.dumps(result, indent=2, ensure_ascii=False))
    print(f"result_file={path}")


if __name__ == "__main__":
    main()
