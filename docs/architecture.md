# 架构说明

## 请求入口顺序

`POST /v1/chat/completions` 的入口顺序固定为：

```text
TokenBucket 限流 -> AdmissionController 准入/并发许可 -> ModelRouter -> mock backend / timeout
```

含义：

- 限流先执行。被限流的请求直接返回 `429`，不进入队列，也不占用并发许可。
- 准入控制第二步执行。容量满时返回 `503`。
- 通过准入后才会进入 ModelRouter。
- backend 调用阶段才处理后端错误、fallback 和 timeout。

## stream=false 链路

```text
客户端
-> FastAPI 路由
-> Pydantic 校验请求体
-> TokenBucket
-> AdmissionController.acquire()
-> ModelRouter.collect_tokens()
-> mock backend 生成所有 token
-> 组装完整 JSON
-> 更新 metrics
-> AdmissionSlot.release()
-> 返回 HTTP JSON
```

`stream=false` 在后端完成前不会返回 body，所以 queue timeout 或 backend timeout 可以直接用 `504 Gateway Timeout` 表达。

返回内容包括：

- `choices`
- `usage`
- 本次请求的 `total_latency_ms`
- `output_tokens`
- `tokens_per_second_single_request`
- `fallback_used`

## stream=true SSE 链路

```text
客户端
-> FastAPI 路由
-> Pydantic 校验请求体
-> TokenBucket
-> AdmissionController.acquire()
-> 返回 StreamingResponse
-> ModelRouter.stream_tokens()
-> mock backend 每生成一个 token 就 yield
-> 包装成 SSE data chunk
-> 正常结束时发送 data: [DONE]
-> 更新 metrics
-> AdmissionSlot.release()
```

SSE token chunk 示例：

```text
data: {"id":"chatcmpl-mock-...","object":"chat.completion.chunk","choices":[{"delta":{"content":"hello_1 "}}]}

data: [DONE]
```

stream 一旦开始，HTTP 状态码已经是 `200`。后续如果发生 stream idle timeout，不能再改成 `504`，只能发送 SSE error event：

```text
event: error
data: {"error":"stream_idle_timeout"}
```

## AdmissionController

AdmissionController 做准入控制和背压。

当前实现使用：

- `asyncio.Semaphore(max_concurrency)` 控制同时处理的请求数。
- `_queue_size` 统计“正在处理 + 正在等待并发许可”的请求数。
- `max_queue_size` 控制总容量。

当 `_queue_size >= max_queue_size` 时，直接返回：

```json
{"error":"queue_overloaded"}
```

HTTP 状态码是 `503 Service Unavailable`。

`queue_wait_ms` 是请求通过容量检查后，等待 semaphore 许可的时间。这个指标可以看出请求是否已经开始排队。

## TokenBucket

TokenBucket 做入口限流。

配置项：

- `LLM_GATEWAY_RATE_LIMIT_CAPACITY`
- `LLM_GATEWAY_RATE_LIMIT_REFILL_RATE_PER_SECOND`

当前实现是惰性补充令牌：不启动后台定时器，而是在每次 `allow()` 或 `retry_after_seconds()` 时，根据距离上次补充的时间计算应补令牌。

被限流时返回：

```json
{"error":"rate_limited"}
```

HTTP 状态码是 `429 Too Many Requests`，并带 `Retry-After` header。

## Timeout

当前有三类 timeout：

- `queue_timeout_ms`：等待准入许可超时。
- `backend_timeout_ms`：`stream=false` 后端总耗时超时。
- `stream_idle_timeout_ms`：`stream=true` 等待下一个 token 超时。

处理方式：

- queue timeout：返回 `504`，body 为 `{"error":"queue_timeout"}`。
- backend timeout：返回 `504`，body 为 `{"error":"backend_timeout"}`。
- stream idle timeout：返回 SSE error event，body 数据为 `{"error":"stream_idle_timeout"}`。

## ModelRouter fallback

ModelRouter 按请求里的 `model` 字段选择 mock backend。

当前支持：

- `mock-fast`
- `mock-slow`
- `mock-error`

fallback 规则：

```text
mock-error -> mock-fast
```

只做一次 fallback，不做无限重试。

fallback 只针对 mock 后端错误。以下情况不会触发 fallback：

- `429`：入口限流。
- `503`：准入容量满。
- `504`：queue/backend/stream timeout。

当前 fallback 不是熔断系统，也不是真实线上健康检查。

## Metrics

`/metrics` 暴露进程内指标。

主要指标：

- 请求数：`request_count`、`success_count`、`error_count`
- 当前状态：`active_requests`、`queue_size`
- 取消：`cancelled_count`
- 限流和准入：`rate_limited_count`、`queue_rejected_count`、`queue_wait_ms_avg`、`queue_wait_ms_p99`
- timeout：`queue_timeout_count`、`backend_timeout_count`、`stream_idle_timeout_count`
- 路由：`route_request_count`、`route_error_count`、`route_failover_count`
- 流式指标：`avg_ttft_ms`、`p99_ttft_ms`、`avg_tpot_ms`、`p99_tpot_ms`
- 吞吐：`tokens_total`、`tokens_per_second_service_aggregate`、`tokens_per_second_single_request_avg`

p99 使用 `collections.deque(maxlen=10000)` 保存最近样本，是近似统计，不是全量历史。

`request_count` 只统计通过限流和准入、真正进入处理阶段的请求。被 TokenBucket 拒绝的 429、被 AdmissionController 拒绝的 503、以及 queue timeout 都有独立计数器，所以它不会等于所有入口请求的总和。

`TTFT` 是服务端 handler 入口到第一个 stream token 准备发出的时间。它包含服务端排队等待和 mock 首 token 生成时间，不包含客户端到服务端的网络耗时。

## 客户端断连取消

stream 生成时，每次 token 准备输出前调用：

```python
await request.is_disconnected()
```

如果客户端已经断开，服务端会：

- 停止继续 yield token。
- 记录 `cancelled_count`。
- 更新本次请求已经产生的 token 数。
- 释放 AdmissionSlot。
- 让 `active_requests` 回到正确值。

另外代码捕获 `asyncio.CancelledError`，用于处理框架层取消。

当前 mock backend 是 async generator。停止消费或 `aclose()` 后，不会继续生成后续 token。真实模型接入时，还需要确认下游 SDK 或推理引擎支持取消。

## Python Semaphore 和 C++ WorkerPool

当前 Python 版本使用 `asyncio.Semaphore`，限制的是协程层面的并发处理数量。

后续如果设计 C++/Muduo 版本，WorkerPool 会是真实线程池或任务池。两者语义相近，都是限制系统同时处理的请求量；实现不同：

- Python Semaphore：协作式调度，适合 MVP。
- C++ WorkerPool：线程和任务队列，需要考虑锁、队列、线程退出和任务取消。

当前仓库没有实现 C++/Muduo。
