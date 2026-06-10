import asyncio
import json
import math
import time
import uuid
from typing import Any

from fastapi import FastAPI, HTTPException, Request
from fastapi.responses import JSONResponse, StreamingResponse

from python_mvp.admission import AdmissionController, AdmissionSlot, QueueOverloadedError
from python_mvp.config import GatewayConfig
from python_mvp.metrics import MetricsStore
from python_mvp.mock_backend import supported_models
from python_mvp.model_router import ModelRouter
from python_mvp.rate_limiter import TokenBucketRateLimiter
from python_mvp.schemas import ChatCompletionRequest
from python_mvp.timeouts import TimeoutConfig


def create_app(config: GatewayConfig | None = None) -> FastAPI:
    gateway_config = config or GatewayConfig.from_env()
    app = FastAPI(title="LLM Serving Gateway Python MVP")

    metrics = MetricsStore()
    app.state.metrics = metrics
    app.state.rate_limiter = TokenBucketRateLimiter(
        capacity=gateway_config.rate_limit_capacity,
        refill_rate_per_second=gateway_config.rate_limit_refill_rate_per_second,
    )
    app.state.admission = AdmissionController(
        max_concurrency=gateway_config.max_concurrency,
        max_queue_size=gateway_config.max_queue_size,
    )
    app.state.timeout_config = TimeoutConfig(
        queue_timeout_ms=gateway_config.queue_timeout_ms,
        backend_timeout_ms=gateway_config.backend_timeout_ms,
        stream_idle_timeout_ms=gateway_config.stream_idle_timeout_ms,
    )
    app.state.model_router = ModelRouter(metrics)

    @app.get("/health")
    async def health() -> dict[str, str | list[str]]:
        return {"status": "ok", "supported_models": supported_models()}

    @app.get("/metrics")
    async def get_metrics() -> dict[str, float | int]:
        metrics_store: MetricsStore = app.state.metrics
        admission: AdmissionController = app.state.admission
        snapshot = await metrics_store.snapshot()
        snapshot.update(await admission.snapshot())
        return snapshot

    @app.post("/v1/chat/completions")
    async def chat_completions(chat_request: ChatCompletionRequest, request: Request):
        metrics_store: MetricsStore = request.app.state.metrics
        rate_limiter: TokenBucketRateLimiter = request.app.state.rate_limiter
        admission: AdmissionController = request.app.state.admission
        timeout_config: TimeoutConfig = request.app.state.timeout_config
        model_router: ModelRouter = request.app.state.model_router
        request_start = time.perf_counter()

        if not await rate_limiter.allow():
            retry_after = max(1, math.ceil(await rate_limiter.retry_after_seconds()))
            await metrics_store.rate_limited()
            return JSONResponse(
                status_code=429,
                headers={"Retry-After": str(retry_after)},
                content={"error": "rate_limited"},
            )

        try:
            admission_slot = await asyncio.wait_for(
                admission.acquire(),
                timeout=timeout_config.queue_timeout_seconds,
            )
        except TimeoutError:
            await metrics_store.queue_timeout()
            return JSONResponse(
                status_code=504,
                content={"error": "queue_timeout"},
            )
        except QueueOverloadedError:
            return JSONResponse(
                status_code=503,
                content={"error": "queue_overloaded"},
            )

        if chat_request.stream:
            await metrics_store.request_started(stream=True)
            return StreamingResponse(
                _stream_chat_completion(
                    chat_request,
                    request,
                    admission_slot,
                    timeout_config.stream_idle_timeout_seconds,
                    request_start,
                    metrics_store,
                    model_router,
                ),
                media_type="text/event-stream",
            )

        await metrics_store.request_started(stream=False)
        try:
            completion = await asyncio.wait_for(
                model_router.collect_tokens(
                    chat_request.model,
                    chat_request.messages,
                    chat_request.max_tokens,
                ),
                timeout=timeout_config.backend_timeout_seconds,
            )
            output_tokens = completion.tokens
            latency_ms = _elapsed_ms(request_start)
            output_token_count = len(output_tokens)
            single_request_tps = _tokens_per_second(output_token_count, latency_ms)
            await metrics_store.finish_success(
                latency_ms=latency_ms,
                output_tokens=output_token_count,
                tokens_per_second_single_request=single_request_tps,
            )
            completion_id = f"chatcmpl-mock-{uuid.uuid4().hex}"
            return {
                "id": completion_id,
                "object": "chat.completion",
                "created": int(time.time()),
                "model": completion.model,
                "choices": [
                    {
                        "index": 0,
                        "message": {
                            "role": "assistant",
                            "content": "".join(output_tokens),
                        },
                        "finish_reason": "stop",
                    }
                ],
                "usage": {
                    "prompt_tokens": 0,
                    "completion_tokens": output_token_count,
                    "total_tokens": output_token_count,
                },
                "metrics": {
                    "total_latency_ms": latency_ms,
                    "output_tokens": output_token_count,
                    "tokens_per_second_single_request": single_request_tps,
                    "fallback_used": completion.fallback_used,
                },
            }
        except ValueError as exc:
            await metrics_store.finish_error(latency_ms=_elapsed_ms(request_start))
            raise HTTPException(status_code=400, detail=str(exc)) from exc
        except TimeoutError:
            await metrics_store.finish_backend_timeout(
                latency_ms=_elapsed_ms(request_start)
            )
            return JSONResponse(
                status_code=504,
                content={"error": "backend_timeout"},
            )
        except asyncio.CancelledError:
            await metrics_store.finish_cancelled(
                latency_ms=_elapsed_ms(request_start),
                output_tokens=0,
                tokens_per_second_single_request=0.0,
            )
            raise
        except Exception as exc:
            await metrics_store.finish_error(latency_ms=_elapsed_ms(request_start))
            raise HTTPException(status_code=500, detail=str(exc)) from exc
        finally:
            await admission_slot.release()

    return app


app = create_app()


async def _stream_chat_completion(
    chat_request: ChatCompletionRequest,
    request: Request,
    admission_slot: AdmissionSlot,
    stream_idle_timeout_seconds: float,
    request_start: float,
    metrics: MetricsStore,
    model_router: ModelRouter,
):
    completion_id = f"chatcmpl-mock-{uuid.uuid4().hex}"
    output_tokens = 0
    ttft_ms: float | None = None
    tpot_ms_samples: list[float] = []
    previous_token_time: float | None = None
    finished = False

    async def finish_cancelled_once() -> None:
        nonlocal finished
        if finished:
            return
        finished = True
        latency_ms = _elapsed_ms(request_start)
        await metrics.finish_cancelled(
            latency_ms=latency_ms,
            output_tokens=output_tokens,
            tokens_per_second_single_request=_tokens_per_second(
                output_tokens,
                latency_ms,
            ),
            ttft_ms=ttft_ms,
            tpot_ms_samples=tpot_ms_samples,
        )

    try:
        token_stream = model_router.stream_tokens(
            chat_request.model,
            chat_request.messages,
            chat_request.max_tokens,
        )
        while True:
            try:
                routed_token = await asyncio.wait_for(
                    anext(token_stream),
                    timeout=stream_idle_timeout_seconds,
                )
            except StopAsyncIteration:
                break
            except TimeoutError:
                if not finished:
                    finished = True
                    latency_ms = _elapsed_ms(request_start)
                    await metrics.finish_stream_idle_timeout(
                        latency_ms=latency_ms,
                        output_tokens=output_tokens,
                        tokens_per_second_single_request=_tokens_per_second(
                            output_tokens,
                            latency_ms,
                        ),
                        ttft_ms=ttft_ms,
                        tpot_ms_samples=tpot_ms_samples,
                    )
                await token_stream.aclose()
                yield _sse_error_event("stream_idle_timeout")
                return

            if await request.is_disconnected():
                await finish_cancelled_once()
                return

            now = time.perf_counter()
            if output_tokens == 0:
                ttft_ms = (now - request_start) * 1000
            elif previous_token_time is not None:
                tpot_ms_samples.append((now - previous_token_time) * 1000)
            previous_token_time = now
            output_tokens += 1

            yield _sse_data(
                {
                    "id": completion_id,
                    "object": "chat.completion.chunk",
                    "created": int(time.time()),
                    "model": routed_token.model,
                    "choices": [
                        {
                            "index": 0,
                            "delta": {"content": routed_token.token},
                            "finish_reason": None,
                        }
                    ],
                }
            )

        latency_ms = _elapsed_ms(request_start)
        await metrics.finish_success(
            latency_ms=latency_ms,
            output_tokens=output_tokens,
            tokens_per_second_single_request=_tokens_per_second(
                output_tokens,
                latency_ms,
            ),
            ttft_ms=ttft_ms,
            tpot_ms_samples=tpot_ms_samples,
        )
        finished = True
        yield _sse_data(
            {
                "id": completion_id,
                "object": "chat.completion.chunk",
                "created": int(time.time()),
                "model": chat_request.model,
                "choices": [
                    {"index": 0, "delta": {}, "finish_reason": "stop"}
                ],
            }
        )
        yield "data: [DONE]\n\n"
    except asyncio.CancelledError:
        await finish_cancelled_once()
        raise
    except ValueError as exc:
        if not finished:
            finished = True
            await metrics.finish_error(latency_ms=_elapsed_ms(request_start))
        yield _sse_error(str(exc))
        yield "data: [DONE]\n\n"
    except Exception as exc:
        if not finished:
            finished = True
            await metrics.finish_error(latency_ms=_elapsed_ms(request_start))
        yield _sse_error(str(exc))
        yield "data: [DONE]\n\n"
    finally:
        await admission_slot.release()


def _sse_data(payload: dict[str, Any]) -> str:
    return f"data: {json.dumps(payload, ensure_ascii=False)}\n\n"


def _sse_error(message: str) -> str:
    payload = {"error": {"message": message, "type": "mock_backend_error"}}
    return f"event: error\ndata: {json.dumps(payload, ensure_ascii=False)}\n\n"


def _sse_error_event(error: str) -> str:
    payload = {"error": error}
    data = json.dumps(payload, ensure_ascii=False, separators=(",", ":"))
    return f"event: error\ndata: {data}\n\n"


def _elapsed_ms(start: float) -> float:
    return (time.perf_counter() - start) * 1000


def _tokens_per_second(output_tokens: int, latency_ms: float) -> float:
    if output_tokens <= 0 or latency_ms <= 0:
        return 0.0
    return output_tokens / (latency_ms / 1000)
