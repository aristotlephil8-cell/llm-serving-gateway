# LLM Serving Gateway

[![Python tests](https://github.com/aristotlephil8-cell/llm-serving-gateway/actions/workflows/python-tests.yml/badge.svg)](https://github.com/aristotlephil8-cell/llm-serving-gateway/actions/workflows/python-tests.yml)

## 项目简介

这是一个 Python/FastAPI 实现的 LLM Serving Gateway MVP。

当前不接真实大模型，不调用外部 API，不需要 GPU。后端用 mock token 生成器模拟流式输出，重点放在网关层能力：请求入口治理、SSE 流式返回、TTFT/TPOT/tokens/s 指标、客户端断连取消。

mock 指标只反映 mock 生成器节奏，不代表真实模型推理性能。

## 已实现功能

- `GET /health`
- `GET /metrics`
- `POST /v1/chat/completions`
- OpenAI Chat Completions 风格请求体
- `stream=false` 完整 JSON 返回
- `stream=true` SSE 流式返回
- mock backend：
  - `mock-fast`：约 20ms 生成 1 个 token
  - `mock-slow`：约 100ms 生成 1 个 token
  - `mock-error`：随机失败，用于验证错误和 fallback 路径
- TTFT、TPOT、tokens/s 指标
- 客户端断连检测和取消计数
- AdmissionController：基于 `asyncio.Semaphore` 的并发限制和容量控制
- TokenBucket：入口限流，惰性补充令牌
- timeout：
  - `queue_timeout_ms`
  - `backend_timeout_ms`
  - `stream_idle_timeout_ms`
- ModelRouter：按 `model` 路由，`mock-error` 失败后可 fallback 到 `mock-fast`
- metrics 使用内存态有界样本窗口统计近似 p99

## 目录结构

```text
.
├── benchmark/              # 压测脚本和 curl 示例
│   ├── bench_non_stream.py
│   ├── bench_stream.py
│   ├── run_baseline.py
│   ├── run_overload.py
│   └── run_failover.py
├── config/                 # mock 配置
├── docs/                   # 架构、压测、开发记录
├── python_mvp/             # FastAPI MVP
│   ├── main.py
│   ├── config.py
│   ├── admission.py
│   ├── rate_limiter.py
│   ├── timeouts.py
│   ├── model_router.py
│   ├── metrics.py
│   └── mock_backend.py
├── tests/                  # pytest 自动化测试
├── requirements.txt
└── README.md
```

## 启动方式

安装依赖：

```powershell
python -m venv .venv
.\.venv\Scripts\Activate.ps1
pip install -r requirements.txt
```

启动服务：

```powershell
python -m uvicorn python_mvp.main:app --host 127.0.0.1 --port 8000
```

可选环境变量：

```powershell
$env:LLM_GATEWAY_MAX_CONCURRENCY="8"
$env:LLM_GATEWAY_MAX_QUEUE_SIZE="64"
$env:LLM_GATEWAY_RATE_LIMIT_CAPACITY="100"
$env:LLM_GATEWAY_RATE_LIMIT_REFILL_RATE_PER_SECOND="50"
$env:LLM_GATEWAY_QUEUE_TIMEOUT_MS="30000"
$env:LLM_GATEWAY_BACKEND_TIMEOUT_MS="60000"
$env:LLM_GATEWAY_STREAM_IDLE_TIMEOUT_MS="30000"
```

## curl 测试

健康检查：

```powershell
curl.exe http://127.0.0.1:8000/health
```

非流式请求：

```powershell
curl.exe --% -s http://127.0.0.1:8000/v1/chat/completions -H "Content-Type: application/json" -d "{\"model\":\"mock-fast\",\"messages\":[{\"role\":\"user\",\"content\":\"hello\"}],\"stream\":false,\"max_tokens\":8}"
```

流式请求：

```powershell
curl.exe --% -N http://127.0.0.1:8000/v1/chat/completions -H "Content-Type: application/json" -d "{\"model\":\"mock-slow\",\"messages\":[{\"role\":\"user\",\"content\":\"hello\"}],\"stream\":true,\"max_tokens\":8}"
```

限流验证：

```powershell
$env:LLM_GATEWAY_RATE_LIMIT_CAPACITY="1"
$env:LLM_GATEWAY_RATE_LIMIT_REFILL_RATE_PER_SECOND="0.1"
python -m uvicorn python_mvp.main:app --host 127.0.0.1 --port 8000
```

连续发两次请求，第二次预期返回 `429`，body 为：

```json
{"error":"rate_limited"}
```

overload 验证：

```powershell
$env:LLM_GATEWAY_MAX_CONCURRENCY="1"
$env:LLM_GATEWAY_MAX_QUEUE_SIZE="1"
python -m uvicorn python_mvp.main:app --host 127.0.0.1 --port 8000
```

并发超过容量时预期返回 `503`，body 为：

```json
{"error":"queue_overloaded"}
```

non-stream timeout 验证：

```powershell
$env:LLM_GATEWAY_BACKEND_TIMEOUT_MS="50"
python -m uvicorn python_mvp.main:app --host 127.0.0.1 --port 8000
curl.exe --% -i -s http://127.0.0.1:8000/v1/chat/completions -H "Content-Type: application/json" -d "{\"model\":\"mock-slow\",\"messages\":[{\"role\":\"user\",\"content\":\"timeout\"}],\"stream\":false,\"max_tokens\":5}"
```

预期返回 `504`：

```json
{"error":"backend_timeout"}
```

stream idle timeout 验证：

```powershell
$env:LLM_GATEWAY_STREAM_IDLE_TIMEOUT_MS="50"
python -m uvicorn python_mvp.main:app --host 127.0.0.1 --port 8000
curl.exe --% -N http://127.0.0.1:8000/v1/chat/completions -H "Content-Type: application/json" -d "{\"model\":\"mock-slow\",\"messages\":[{\"role\":\"user\",\"content\":\"timeout\"}],\"stream\":true,\"max_tokens\":5}"
```

预期返回 SSE error event：

```text
event: error
data: {"error":"stream_idle_timeout"}
```

## 自动化测试

运行测试：

```powershell
pytest
```

当前测试使用 `httpx.ASGITransport` 进程内调用 FastAPI app，不启动 uvicorn，也不占用端口。

覆盖路径：

- `/health`
- `/metrics`
- `stream=false` JSON 返回
- `stream=true` SSE 返回
- 429 rate limit
- 503 queue overload
- 504 backend timeout
- SSE `stream_idle_timeout`
- `mock-error` fallback
- `active_requests` / `queue_size` 释放检查

说明：

- fallback 测试会固定 `mock-error` 的随机失败结果，避免测试随机失败。
- timeout 测试会保留时间余量，避免 CI 环境调度抖动造成误判。
- 真实客户端 `Ctrl+C` 断连仍建议用 curl 手工验证。

## 压测方法

非流式基线：

```powershell
python benchmark/bench_non_stream.py --concurrency 8 --total-requests 100 --model mock-fast --max-tokens 32
```

流式基线：

```powershell
python benchmark/bench_stream.py --concurrency 8 --total-requests 100 --model mock-slow --max-tokens 32
```

一组基线：

```powershell
python benchmark/run_baseline.py --concurrency 8 --total-requests 100 --max-tokens 32
```

治理路径验证：

```powershell
python benchmark/run_overload.py --start-port 8100
```

fallback 验证：

```powershell
python benchmark/run_failover.py --base-url http://127.0.0.1:8000 --max-attempts 50 --max-tokens 8
```

压测结果会输出到终端，并写入 `benchmark/results/`。结果 JSON 不提交到仓库。没实际运行出的数据写“待运行”。

## metrics 示例

```powershell
curl.exe http://127.0.0.1:8000/metrics
```

示例字段：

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
  "p99_ttft_ms": 105.0,
  "avg_tpot_ms": 100.0,
  "p99_tpot_ms": 105.0,
  "tokens_per_second_service_aggregate": 4.2,
  "tokens_per_second_single_request_avg": 31.0,
  "queue_size": 0,
  "queue_rejected_count": 0,
  "queue_wait_ms_avg": 0.0,
  "queue_wait_ms_p99": 0.0,
  "max_concurrency": 8,
  "max_queue_size": 64,
  "sample_window_size": 10000
}
```

说明：

- `request_count`：通过限流和准入、真正进入处理阶段的请求数。429、503、queue timeout 有各自的计数器，不合并进这个字段。
- `TTFT`：服务端 handler 入口到第一个 stream token 准备发出；包含服务端排队等待，不包含客户端到服务端的网络耗时。
- `TPOT`：从第 2 个 token 开始统计相邻 token 间隔，不包含首 token。
- `tokens_per_second_single_request_avg`：单请求 tokens/s 的平均值。
- `tokens_per_second_service_aggregate`：进程启动以来总输出 token 数 / 进程运行时间。
- p99 基于最近 `sample_window_size` 个样本近似统计，不是全量历史。

## 当前限制

- mock backend 不是真实模型。
- TTFT、TPOT、tokens/s 不是真实模型推理性能。
- metrics 是进程内内存态，重启后清零。
- 多 worker 下 metrics、限流桶、队列状态不共享。
- AdmissionController 是进程内协作式并发限制，不是分布式队列。
- TokenBucket 是进程内限流，不是全局限流。
- ModelRouter fallback 只针对 mock 后端错误，不是真实健康检查或熔断。
- 还没有接入 vLLM、Triton、TensorRT、CUDA。
- 还没有 C++/Muduo 实现。

## 后续计划

- 落地 C++/Muduo 版本的 WorkerPool 和网关链路（目前只有设计文档）。
- 在明确需要时，再评估真实推理后端接入方式。
