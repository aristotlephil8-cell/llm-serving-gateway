# LLM Serving Gateway / 大模型推理服务网关

这是一个求职项目，用 Python/FastAPI 做一个小型 LLM Serving Gateway MVP。

本阶段只做网关侧能力：SSE 流式返回、TTFT/TPOT 统计、tokens/s 统计、客户端断连处理。后端是 mock token 生成器，不接真实模型。

## 当前边界

- 不做 C++。
- 不调用 OpenAI 或其他外部 API。
- 不需要 GPU。
- 不接 vLLM、Triton、TensorRT、CUDA、NCCL。

## 已实现接口

- `GET /health`
- `GET /metrics`
- `POST /v1/chat/completions`

`/v1/chat/completions` 接收 OpenAI Chat Completions 风格请求：

```json
{
  "model": "mock-fast",
  "messages": [{"role": "user", "content": "hello"}],
  "stream": false,
  "max_tokens": 32
}
```

## Mock 模型

- `mock-fast`：约 20ms 生成 1 个 token。
- `mock-slow`：约 100ms 生成 1 个 token。
- `mock-error`：随机失败，用来验证错误路径。

这些数字只代表 mock 生成器的节奏，不是真实大模型推理性能。

## 指标口径

- `TTFT`：请求开始到第一个 SSE token chunk 发出。
- `TPOT`：从第 2 个 token 开始统计相邻 token 间隔；首 token 时间只算入 TTFT。
- `tokens_per_second_single_request`：单个请求的输出 token 数 / 请求总耗时。
- `tokens_per_second_service_aggregate`：服务启动以来输出 token 总数 / 服务运行时间。
- `queue_wait_ms`：请求等待并发许可的时间。
- `rate_limited_count`：被 TokenBucket 拒绝的请求数。
- `queue_timeout_count`：等待准入许可超时的次数。
- `backend_timeout_count`：非流式后端总耗时超时的次数。
- `stream_idle_timeout_count`：流式输出等待下一个 token 超时的次数。
- `route_request_count`：进入 ModelRouter 的请求数。
- `route_error_count`：模型后端错误次数。
- `route_failover_count`：fallback 次数。

p99 使用最近 `10000` 个样本的有界窗口近似统计，样本不会无限增长。

## 安装

```powershell
python -m venv .venv
.\.venv\Scripts\Activate.ps1
pip install -r requirements.txt
```

## 启动

```powershell
python -m uvicorn python_mvp.main:app --reload --host 127.0.0.1 --port 8000
```

AdmissionController 默认参数：

- `LLM_GATEWAY_MAX_CONCURRENCY=8`
- `LLM_GATEWAY_MAX_QUEUE_SIZE=64`

TokenBucket 默认参数：

- `LLM_GATEWAY_RATE_LIMIT_CAPACITY=100`
- `LLM_GATEWAY_RATE_LIMIT_REFILL_RATE_PER_SECOND=50`

Timeout 默认参数：

- `LLM_GATEWAY_QUEUE_TIMEOUT_MS=30000`
- `LLM_GATEWAY_BACKEND_TIMEOUT_MS=60000`
- `LLM_GATEWAY_STREAM_IDLE_TIMEOUT_MS=30000`

小容量验证：

```powershell
$env:LLM_GATEWAY_MAX_CONCURRENCY="1"
$env:LLM_GATEWAY_MAX_QUEUE_SIZE="2"
python -m uvicorn python_mvp.main:app --host 127.0.0.1 --port 8000
```

## 健康检查

```powershell
curl.exe http://127.0.0.1:8000/health
```

预期返回：

```json
{"status":"ok","supported_models":["mock-error","mock-fast","mock-slow"]}
```

## 非流式请求

```powershell
curl.exe --% -s http://127.0.0.1:8000/v1/chat/completions -H "Content-Type: application/json" -d "{\"model\":\"mock-fast\",\"messages\":[{\"role\":\"user\",\"content\":\"hello\"}],\"stream\":false,\"max_tokens\":8}"
```

返回完整 JSON，包含 `choices`、`usage` 和本次请求指标：

```json
{
  "model": "mock-fast",
  "usage": {
    "completion_tokens": 8,
    "total_tokens": 8
  },
  "metrics": {
    "total_latency_ms": 160.0,
    "output_tokens": 8,
    "tokens_per_second_single_request": 50.0
  }
}
```

实际耗时会受机器和事件循环调度影响。

## 流式请求

```powershell
curl.exe --% -N http://127.0.0.1:8000/v1/chat/completions -H "Content-Type: application/json" -d "{\"model\":\"mock-slow\",\"messages\":[{\"role\":\"user\",\"content\":\"hello\"}],\"stream\":true,\"max_tokens\":8}"
```

预期可以连续看到 SSE chunk：

```text
data: {"id":"chatcmpl-mock-...","object":"chat.completion.chunk",...}

data: {"id":"chatcmpl-mock-...","object":"chat.completion.chunk",...}

data: [DONE]
```

## 查看指标

```powershell
curl.exe http://127.0.0.1:8000/metrics
```

重点看这些字段：

```json
{
  "request_count": 2,
  "success_count": 2,
  "error_count": 0,
  "active_requests": 0,
  "cancelled_count": 0,
  "rate_limited_count": 0,
  "queue_timeout_count": 0,
  "backend_timeout_count": 0,
  "stream_idle_timeout_count": 0,
  "route_request_count": 2,
  "route_error_count": 0,
  "route_failover_count": 0,
  "avg_ttft_ms": 100.0,
  "p99_ttft_ms": 100.0,
  "avg_tpot_ms": 100.0,
  "p99_tpot_ms": 105.0,
  "tokens_per_second_service_aggregate": 4.2,
  "tokens_per_second_single_request_avg": 31.0,
  "queue_size": 0,
  "queue_rejected_count": 0,
  "queue_wait_ms_avg": 0.0,
  "queue_wait_ms_p99": 0.0,
  "max_concurrency": 8,
  "sample_window_size": 10000
}
```

## 准入控制验证

用小容量启动服务：

```powershell
$env:LLM_GATEWAY_MAX_CONCURRENCY="1"
$env:LLM_GATEWAY_MAX_QUEUE_SIZE="2"
python -m uvicorn python_mvp.main:app --host 127.0.0.1 --port 8000
```

并发请求超过容量时，会返回：

```json
{"error":"queue_overloaded"}
```

再查看：

```powershell
curl.exe http://127.0.0.1:8000/metrics
```

重点看：

- `queue_size`
- `queue_rejected_count`
- `queue_wait_ms_avg`
- `queue_wait_ms_p99`
- `max_concurrency`

## 限流验证

用小 TokenBucket 启动服务：

```powershell
$env:LLM_GATEWAY_RATE_LIMIT_CAPACITY="1"
$env:LLM_GATEWAY_RATE_LIMIT_REFILL_RATE_PER_SECOND="0.1"
python -m uvicorn python_mvp.main:app --host 127.0.0.1 --port 8000
```

连续请求两次：

```powershell
curl.exe --% -i -s http://127.0.0.1:8000/v1/chat/completions -H "Content-Type: application/json" -d "{\"model\":\"mock-fast\",\"messages\":[{\"role\":\"user\",\"content\":\"hello\"}],\"stream\":false,\"max_tokens\":1}"
curl.exe --% -i -s http://127.0.0.1:8000/v1/chat/completions -H "Content-Type: application/json" -d "{\"model\":\"mock-fast\",\"messages\":[{\"role\":\"user\",\"content\":\"hello\"}],\"stream\":false,\"max_tokens\":1}"
```

第二次预期返回：

```text
HTTP/1.1 429 Too Many Requests
Retry-After: ...
```

body：

```json
{"error":"rate_limited"}
```

再查看：

```powershell
curl.exe http://127.0.0.1:8000/metrics
```

重点看：

- `rate_limited_count`
- `queue_size`
- `active_requests`

## Timeout 验证

非流式 backend timeout：

```powershell
$env:LLM_GATEWAY_BACKEND_TIMEOUT_MS="50"
python -m uvicorn python_mvp.main:app --host 127.0.0.1 --port 8000
```

请求 `mock-slow`：

```powershell
curl.exe --% -i -s http://127.0.0.1:8000/v1/chat/completions -H "Content-Type: application/json" -d "{\"model\":\"mock-slow\",\"messages\":[{\"role\":\"user\",\"content\":\"timeout\"}],\"stream\":false,\"max_tokens\":5}"
```

预期返回：

```text
HTTP/1.1 504 Gateway Timeout
```

body：

```json
{"error":"backend_timeout"}
```

流式 idle timeout：

```powershell
$env:LLM_GATEWAY_STREAM_IDLE_TIMEOUT_MS="50"
python -m uvicorn python_mvp.main:app --host 127.0.0.1 --port 8000
```

请求 `mock-slow`：

```powershell
curl.exe --% -N http://127.0.0.1:8000/v1/chat/completions -H "Content-Type: application/json" -d "{\"model\":\"mock-slow\",\"messages\":[{\"role\":\"user\",\"content\":\"timeout\"}],\"stream\":true,\"max_tokens\":5}"
```

预期返回 SSE error event：

```text
event: error
data: {"error":"stream_idle_timeout"}
```

## ModelRouter 验证

`mock-fast` 和 `mock-slow` 正常路由：

```powershell
curl.exe --% -s http://127.0.0.1:8000/v1/chat/completions -H "Content-Type: application/json" -d "{\"model\":\"mock-fast\",\"messages\":[{\"role\":\"user\",\"content\":\"hello\"}],\"stream\":false,\"max_tokens\":2}"
curl.exe --% -s http://127.0.0.1:8000/v1/chat/completions -H "Content-Type: application/json" -d "{\"model\":\"mock-slow\",\"messages\":[{\"role\":\"user\",\"content\":\"hello\"}],\"stream\":false,\"max_tokens\":2}"
```

`mock-error` 失败时会尝试 fallback 到 `mock-fast`，只重试一次：

```powershell
curl.exe --% -s http://127.0.0.1:8000/v1/chat/completions -H "Content-Type: application/json" -d "{\"model\":\"mock-error\",\"messages\":[{\"role\":\"user\",\"content\":\"fallback\"}],\"stream\":false,\"max_tokens\":8}"
```

因为 `mock-error` 是随机失败，可能需要多请求几次才能看到 fallback。成功 fallback 时，响应里的 `model` 会变成 `mock-fast`，`metrics.fallback_used=true`，`route_failover_count` 增加。

## 压测命令

非流式基线：

```powershell
python benchmark/bench_non_stream.py --concurrency 8 --requests 100 --model mock-fast --max-tokens 32
```

流式基线：

```powershell
python benchmark/bench_stream.py --concurrency 8 --requests 100 --model mock-slow --max-tokens 32
```

结果会输出到终端，并写入 `benchmark/results/`。仓库不提交压测 JSON；没实际运行时，结果状态写“待运行”。

## 断连验证

先启动一个长流式请求：

```powershell
$bodyPath = Join-Path $env:TEMP "llm_gateway_cancel_body.json"
Set-Content -LiteralPath $bodyPath -Value '{"model":"mock-slow","messages":[{"role":"user","content":"cancel me"}],"stream":true,"max_tokens":100}'
curl.exe -N http://127.0.0.1:8000/v1/chat/completions -H "Content-Type: application/json" -d "@$bodyPath"
```

看到几个 chunk 后按 `Ctrl+C`，再查：

```powershell
curl.exe http://127.0.0.1:8000/metrics
```

判断依据：

- `cancelled_count` 增加。
- `active_requests` 回到 `0`。
- 输出 token 数不会继续增长到 `max_tokens=100`。

## 当前限制

- mock 指标不代表真实 LLM 性能。
- metrics 存在内存里，进程重启后清零。
- 多 worker 下 metrics 不共享。
- p99 是最近窗口近似值，不是全量历史。
- AdmissionController 是进程内准入控制，不是分布式队列。
- TokenBucket 是进程内限流，多 worker 不共享。
- timeout 是进程内控制，多 worker 不共享。
- ModelRouter fallback 只针对 mock 后端错误，不是真实线上健康检查。
- C++/Muduo 是后续阶段。
