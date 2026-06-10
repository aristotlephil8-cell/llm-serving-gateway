# 开发记录

## Step 1：Python MVP

先把项目骨架搭起来：

- `README.md`
- `docs/`
- `python_mvp/`
- `benchmark/`
- `config/`

在 `python_mvp/` 里用 FastAPI 做了三个接口：

- `GET /health`
- `GET /metrics`
- `POST /v1/chat/completions`

这一版没有接真实模型。后端用三个 mock：

- `mock-fast`：约 20ms/token
- `mock-slow`：约 100ms/token
- `mock-error`：随机失败

重点做了 `stream=true` 的 SSE 返回、TTFT、TPOT、tokens/s 和客户端断连检测。TPOT 明确从第二个 token 开始算，不把首 token 等待时间混进去。

## Step 2：基础压测脚本

补了两个压测脚本：

- `benchmark/bench_non_stream.py`
- `benchmark/bench_stream.py`

non-stream 统计请求成功数、错误数、QPS、latency。

stream 单独统计 TTFT、TPOT 和 tokens/s。SSE 不能只用普通 HTTP 压测工具看总耗时，否则看不清首 token 和 token 间隔。

压测结果输出 JSON，写到 `benchmark/results/`。这个目录里的结果文件不提交。

## Step 3：面试说明初稿

整理了 `docs/interview_notes.md`。

这一版主要把几个口径先写清楚：

- mock-fast / mock-slow 的数字只代表 mock 生成器节奏。
- TTFT / TPOT / tokens/s 不是真实 LLM decode 性能。
- 项目价值在于 Gateway 测量管道、SSE、取消传播和入口治理。

这一步主要是防止后面写 README 或简历时过度包装。

## Step 4：AdmissionController

增加 `python_mvp/admission.py`。

实现内容：

- 用 `asyncio.Semaphore(max_concurrency)` 限制同时处理的请求数。
- 用 `_queue_size` 控制“处理中 + 等待中”的总量。
- 超过 `max_queue_size` 返回 `503`，body 是 `{"error":"queue_overloaded"}`。
- 记录 `queue_wait_ms`。
- metrics 增加 queue 相关字段。

验证时用 `max_concurrency=1` 和小 `max_queue_size` 看到了等待和 overload。

## Step 5：TokenBucket 限流

增加 `python_mvp/rate_limiter.py`。

实现内容：

- `capacity`
- `refill_rate_per_second`
- `allow()`
- `retry_after_seconds()`

TokenBucket 放在入口最前面。被限流的请求直接返回 `429`，带 `Retry-After`，不进入 AdmissionController，也不占 semaphore。

这一版只做入口限流，不做用户级、模型级或分布式限流。

## Step 6：Timeout

增加 timeout 配置：

- `queue_timeout_ms`
- `backend_timeout_ms`
- `stream_idle_timeout_ms`

non-stream：

- 排队超时返回 `504 queue_timeout`。
- 后端总耗时超时返回 `504 backend_timeout`。

stream：

- SSE 开始后不能再改 HTTP 状态码。
- 等下一个 token 超时后发送 SSE error event：

```text
event: error
data: {"error":"stream_idle_timeout"}
```

这一步重点检查了异常路径里 `active_requests`、semaphore 和 queue 计数能释放。

## Step 7：ModelRouter 和 fallback

增加 `python_mvp/model_router.py`。

支持按 model 名称路由：

- `mock-fast`
- `mock-slow`
- `mock-error`

fallback 规则：

```text
mock-error -> mock-fast
```

只做一次 fallback。只针对 mock 后端错误，不针对 429、503、504。

这一版不是健康检查，也不是熔断系统，只是把最小模型路由链路跑通。

## Step 8：压测对比脚本

补了三组脚本：

- `benchmark/run_baseline.py`
- `benchmark/run_overload.py`
- `benchmark/run_failover.py`

baseline 看正常路径：

- `mock-fast non-stream`
- `mock-fast stream`
- `mock-slow stream`

overload 看治理路径：

- 429
- 503
- 504
- SSE error

failover 看 `mock-error` 是否触发 fallback，以及 `route_failover_count` 是否增加。

文档里明确：没实际跑出的数据写“待运行”，不手写压测数字。

## Step 9：代码审查和小修

按检查清单做了一次代码审查：

- 服务启动。
- `/health`。
- `/metrics`。
- stream=false JSON。
- stream=true SSE。
- TTFT / TPOT 口径。
- p99 有界样本。
- 断连取消。
- active_requests、semaphore、queue 释放。
- 429 / 503 / 504 / SSE error / fallback。

审查时发现 stream 的 TTFT 起点偏晚：原来在 stream generator 内部记录 `request_start`，漏掉了入口处理和准入等待时间。

已修成：请求进入 handler 时记录 `request_start`，再传入 stream generator。这样 TTFT 更接近“收到请求到首 token 发出”的口径。
