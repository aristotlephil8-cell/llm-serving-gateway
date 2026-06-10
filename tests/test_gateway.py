import asyncio

import httpx

from python_mvp import mock_backend
from python_mvp.config import GatewayConfig
from python_mvp.main import create_app


def run(coro):
    return asyncio.run(coro)


def test_health_and_metrics():
    async def scenario():
        async with client_for_app() as client:
            health = await client.get("/health")
            assert health.status_code == 200
            assert health.json()["status"] == "ok"

            metrics = await client.get("/metrics")
            assert metrics.status_code == 200
            body = metrics.json()
            assert body["request_count"] == 0
            assert body["active_requests"] == 0
            assert body["queue_size"] == 0

    run(scenario())


def test_non_stream_returns_json_and_releases_resources():
    async def scenario():
        async with client_for_app() as client:
            response = await post_chat(
                client,
                model="mock-fast",
                stream=False,
                max_tokens=3,
            )
            assert response.status_code == 200
            body = response.json()
            assert body["object"] == "chat.completion"
            assert body["model"] == "mock-fast"
            assert body["usage"]["completion_tokens"] == 3
            assert body["metrics"]["output_tokens"] == 3

            await assert_resources_released(client)

    run(scenario())


def test_stream_returns_sse_and_records_ttft_tpot():
    async def scenario():
        async with client_for_app() as client:
            response = await post_chat(
                client,
                model="mock-fast",
                stream=True,
                max_tokens=3,
            )
            assert response.status_code == 200
            assert response.headers["content-type"].startswith("text/event-stream")
            assert "data: [DONE]" in response.text

            data_events = [
                line
                for line in response.text.splitlines()
                if line.startswith("data: {")
            ]
            assert len(data_events) == 4

            metrics = (await client.get("/metrics")).json()
            assert metrics["avg_ttft_ms"] > 0
            assert metrics["avg_tpot_ms"] > 0
            assert metrics["tokens_total"] == 3
            await assert_resources_released(client)

    run(scenario())


def test_rate_limit_returns_429_and_does_not_enter_queue():
    config = GatewayConfig(
        rate_limit_capacity=1,
        rate_limit_refill_rate_per_second=0.1,
    )

    async def scenario():
        async with client_for_app(config) as client:
            first = await post_chat(client, max_tokens=1)
            second = await post_chat(client, max_tokens=1)

            assert first.status_code == 200
            assert second.status_code == 429
            assert second.json() == {"error": "rate_limited"}
            assert "retry-after" in second.headers

            metrics = (await client.get("/metrics")).json()
            assert metrics["rate_limited_count"] == 1
            assert metrics["request_count"] == 1
            assert metrics["queue_size"] == 0
            assert metrics["active_requests"] == 0

    run(scenario())


def test_queue_overload_returns_503_and_releases_resources():
    config = GatewayConfig(max_concurrency=1, max_queue_size=1)

    async def scenario():
        async with client_for_app(config) as client:
            responses = await asyncio.gather(
                post_chat(client, model="mock-slow", max_tokens=3),
                post_chat(client, model="mock-slow", max_tokens=3),
            )

            status_codes = sorted(response.status_code for response in responses)
            assert status_codes == [200, 503]
            overloaded = next(response for response in responses if response.status_code == 503)
            assert overloaded.json() == {"error": "queue_overloaded"}

            metrics = (await client.get("/metrics")).json()
            assert metrics["queue_rejected_count"] == 1
            assert metrics["active_requests"] == 0
            assert metrics["queue_size"] == 0

    run(scenario())


def test_backend_timeout_returns_504_and_releases_resources():
    config = GatewayConfig(backend_timeout_ms=50)

    async def scenario():
        async with client_for_app(config) as client:
            response = await post_chat(
                client,
                model="mock-slow",
                stream=False,
                max_tokens=3,
            )
            assert response.status_code == 504
            assert response.json() == {"error": "backend_timeout"}

            metrics = (await client.get("/metrics")).json()
            assert metrics["backend_timeout_count"] == 1
            assert metrics["active_requests"] == 0
            assert metrics["queue_size"] == 0

    run(scenario())


def test_stream_idle_timeout_returns_sse_error_and_releases_resources():
    config = GatewayConfig(stream_idle_timeout_ms=50)

    async def scenario():
        async with client_for_app(config) as client:
            response = await post_chat(
                client,
                model="mock-slow",
                stream=True,
                max_tokens=3,
            )
            assert response.status_code == 200
            assert "event: error" in response.text
            assert 'data: {"error":"stream_idle_timeout"}' in response.text

            metrics = (await client.get("/metrics")).json()
            assert metrics["stream_idle_timeout_count"] == 1
            assert metrics["active_requests"] == 0
            assert metrics["queue_size"] == 0

    run(scenario())


def test_mock_error_fallback_is_deterministic(monkeypatch):
    monkeypatch.setattr(mock_backend.random, "random", lambda: 0.0)

    async def scenario():
        async with client_for_app() as client:
            response = await post_chat(
                client,
                model="mock-error",
                stream=False,
                max_tokens=2,
            )
            assert response.status_code == 200
            body = response.json()
            assert body["model"] == "mock-fast"
            assert body["metrics"]["fallback_used"] is True

            metrics = (await client.get("/metrics")).json()
            assert metrics["route_error_count"] == 1
            assert metrics["route_failover_count"] == 1
            assert metrics["active_requests"] == 0
            assert metrics["queue_size"] == 0

    run(scenario())


def test_unsupported_model_returns_400_and_releases_resources():
    async def scenario():
        async with client_for_app() as client:
            response = await post_chat(
                client,
                model="missing-model",
                stream=False,
                max_tokens=1,
            )
            assert response.status_code == 400
            assert "unsupported model" in response.json()["detail"]

            await assert_resources_released(client)

    run(scenario())


def client_for_app(config: GatewayConfig | None = None) -> httpx.AsyncClient:
    app = create_app(config)
    transport = httpx.ASGITransport(app=app)
    return httpx.AsyncClient(transport=transport, base_url="http://testserver")


async def post_chat(
    client: httpx.AsyncClient,
    *,
    model: str = "mock-fast",
    stream: bool = False,
    max_tokens: int = 1,
) -> httpx.Response:
    return await client.post(
        "/v1/chat/completions",
        json={
            "model": model,
            "messages": [{"role": "user", "content": "hello"}],
            "stream": stream,
            "max_tokens": max_tokens,
        },
    )


async def assert_resources_released(client: httpx.AsyncClient) -> None:
    metrics = (await client.get("/metrics")).json()
    assert metrics["active_requests"] == 0
    assert metrics["queue_size"] == 0
