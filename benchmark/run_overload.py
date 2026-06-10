import argparse
import asyncio
import json
import os
import subprocess
import sys
import time
from datetime import UTC, datetime
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import httpx

from bench_non_stream import run_benchmark as run_non_stream
from bench_non_stream import write_json
from bench_stream import run_benchmark as run_stream


REPO_ROOT = Path(__file__).resolve().parents[1]


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Run overload benchmark suite.")
    parser.add_argument("--start-port", type=int, default=8100)
    parser.add_argument("--output", default="")
    return parser.parse_args()


async def main_async(args: argparse.Namespace) -> dict:
    scenarios = [
        await run_429(args.start_port),
        await run_503(args.start_port + 1),
        await run_504(args.start_port + 2),
        await run_sse_error(args.start_port + 3),
    ]
    return {
        "benchmark": "overload_suite",
        "generated_at": datetime.now(UTC).isoformat(),
        "note": "脚本会临时启动本地服务；未运行时请写待运行。",
        "results": {item["name"]: item for item in scenarios},
    }


async def run_429(port: int) -> dict:
    env = {
        "LLM_GATEWAY_RATE_LIMIT_CAPACITY": "1",
        "LLM_GATEWAY_RATE_LIMIT_REFILL_RATE_PER_SECOND": "0.1",
    }
    return await run_with_server(
        name="rate_limit_429",
        port=port,
        env_overrides=env,
        runner=run_non_stream,
        runner_args=SimpleNamespace(
            url=_url(port),
            concurrency=1,
            total_requests=2,
            requests=2,
            model="mock-fast",
            max_tokens=1,
        ),
    )


async def run_503(port: int) -> dict:
    env = {
        "LLM_GATEWAY_MAX_CONCURRENCY": "1",
        "LLM_GATEWAY_MAX_QUEUE_SIZE": "1",
    }
    return await run_with_server(
        name="queue_overloaded_503",
        port=port,
        env_overrides=env,
        runner=run_non_stream,
        runner_args=SimpleNamespace(
            url=_url(port),
            concurrency=2,
            total_requests=2,
            requests=2,
            model="mock-slow",
            max_tokens=3,
        ),
    )


async def run_504(port: int) -> dict:
    env = {
        "LLM_GATEWAY_BACKEND_TIMEOUT_MS": "50",
    }
    return await run_with_server(
        name="backend_timeout_504",
        port=port,
        env_overrides=env,
        runner=run_non_stream,
        runner_args=SimpleNamespace(
            url=_url(port),
            concurrency=1,
            total_requests=1,
            requests=1,
            model="mock-slow",
            max_tokens=5,
        ),
    )


async def run_sse_error(port: int) -> dict:
    env = {
        "LLM_GATEWAY_STREAM_IDLE_TIMEOUT_MS": "50",
    }
    return await run_with_server(
        name="stream_idle_sse_error",
        port=port,
        env_overrides=env,
        runner=run_stream,
        runner_args=SimpleNamespace(
            url=_url(port),
            concurrency=1,
            total_requests=1,
            requests=1,
            model="mock-slow",
            max_tokens=5,
        ),
    )


async def run_with_server(
    *,
    name: str,
    port: int,
    env_overrides: dict[str, str],
    runner,
    runner_args: SimpleNamespace,
) -> dict:
    process = start_server(port, env_overrides)
    try:
        await wait_for_health(port)
        result = await runner(runner_args)
        metrics = await get_metrics(port)
        return {
            "name": name,
            "port": port,
            "env_overrides": env_overrides,
            "benchmark_result": result,
            "metrics_after": metrics,
        }
    finally:
        stop_server(process)


def start_server(port: int, env_overrides: dict[str, str]) -> subprocess.Popen:
    env = os.environ.copy()
    env.update(
        {
            "LLM_GATEWAY_RATE_LIMIT_CAPACITY": "1000",
            "LLM_GATEWAY_RATE_LIMIT_REFILL_RATE_PER_SECOND": "1000",
            "LLM_GATEWAY_MAX_CONCURRENCY": "8",
            "LLM_GATEWAY_MAX_QUEUE_SIZE": "64",
            "LLM_GATEWAY_QUEUE_TIMEOUT_MS": "30000",
            "LLM_GATEWAY_BACKEND_TIMEOUT_MS": "60000",
            "LLM_GATEWAY_STREAM_IDLE_TIMEOUT_MS": "30000",
        }
    )
    env.update(env_overrides)
    return subprocess.Popen(
        [
            sys.executable,
            "-m",
            "uvicorn",
            "python_mvp.main:app",
            "--host",
            "127.0.0.1",
            "--port",
            str(port),
        ],
        cwd=REPO_ROOT,
        env=env,
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
    )


async def wait_for_health(port: int) -> None:
    url = f"http://127.0.0.1:{port}/health"
    deadline = time.perf_counter() + 10
    async with httpx.AsyncClient(timeout=1.0) as client:
        while time.perf_counter() < deadline:
            try:
                response = await client.get(url)
                if response.status_code == 200:
                    return
            except httpx.HTTPError:
                await asyncio.sleep(0.1)
        raise RuntimeError(f"server on port {port} did not become ready")


async def get_metrics(port: int) -> dict[str, Any]:
    async with httpx.AsyncClient(timeout=5.0) as client:
        response = await client.get(f"http://127.0.0.1:{port}/metrics")
        response.raise_for_status()
        return response.json()


def stop_server(process: subprocess.Popen) -> None:
    process.terminate()
    try:
        process.wait(timeout=5)
    except subprocess.TimeoutExpired:
        process.kill()
        process.wait(timeout=5)


def _url(port: int) -> str:
    return f"http://127.0.0.1:{port}/v1/chat/completions"


def output_path(raw_output: str) -> Path:
    if raw_output:
        return Path(raw_output)
    timestamp = datetime.now(UTC).strftime("%Y%m%d_%H%M%S")
    return Path(__file__).resolve().parent / "results" / f"overload_{timestamp}.json"


def main() -> None:
    args = parse_args()
    result = asyncio.run(main_async(args))
    path = output_path(args.output)
    write_json(path, result)
    print(json.dumps(result, indent=2, ensure_ascii=False))
    print(f"result_file={path}")


if __name__ == "__main__":
    main()
