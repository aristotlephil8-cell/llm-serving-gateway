# 架构说明

## 当前范围

当前项目是 Python/FastAPI MVP。

已实现：

- Chat Completions 风格接口。
- SSE 流式返回。
- mock backend。
- metrics。
- TokenBucket 限流。
- AdmissionController。
- timeout 控制。
- ModelRouter。

未实现：

- C++/Muduo。

## 入口顺序

当前入口顺序固定为：

```text
限流 -> 准入/并发许可 -> ModelRouter -> 后端调用/超时
```

含义：

1. TokenBucket 先判断请求是否允许进入系统。
2. 通过限流后，AdmissionController 再判断容量和并发许可。
3. 通过准入后，进入 ModelRouter。
4. ModelRouter 按 model 名称选择 mock backend。
5. 后端调用受 timeout 控制。

被限流的请求直接返回 429，不进入队列，也不占并发许可。

## TokenBucket

TokenBucket 做进程内限流。

配置项：

- `capacity`：桶容量。
- `refill_rate_per_second`：每秒补充的 token 数。

当前实现是惰性补充 token，不开后台定时器。

每次请求到达时，先根据距离上次补充的时间计算应补 token，再判断是否还有 token 可用。

如果没有 token，返回：

```json
{"error":"rate_limited"}
```

HTTP 状态码是 `429 Too Many Requests`，并带 `Retry-After` header。

## AdmissionController

AdmissionController 做准入控制和背压。

它解决的问题是：不要让 LLM 请求无限进入系统。LLM 请求可能持续很久，如果没有容量边界，等待请求会堆积，延迟会失控。

当前有两个参数：

- `max_concurrency`：同时真正处理的请求数。
- `max_queue_size`：处理中请求 + 等待并发许可的请求总数。

当总数超过 `max_queue_size` 时，直接返回 `503 Service Unavailable`：

```json
{"error":"queue_overloaded"}
```

## Python 实现

Python 版本用 `asyncio.Semaphore(max_concurrency)` 做协作式并发限制。

请求进入时：

1. 先检查总容量。
2. 未超过容量就进入等待集合。
3. 等待 semaphore。
4. 拿到许可后开始处理。
5. 等待 semaphore 的时间记为 `queue_wait_ms`。
6. 请求成功、失败或取消后释放许可。

这不是线程池。它限制的是 async request handler 的并发执行。

## Timeout

当前有三类 timeout：

- `queue_timeout_ms`：等待准入许可的最长时间。
- `backend_timeout_ms`：`stream=false` 后端总耗时上限。
- `stream_idle_timeout_ms`：`stream=true` 等待下一个 token 的最长空闲时间。

非流式请求还没返回 HTTP body，超时后可以直接返回 `504 Gateway Timeout`。

流式请求一旦开始返回 SSE，HTTP 状态码已经是 200，不能再改成 504。此时如果等待下一个 token 超时，只能发送 SSE error event：

```text
event: error
data: {"error":"stream_idle_timeout"}
```

## ModelRouter

ModelRouter 做最小模型路由。

当前支持：

- `mock-fast`
- `mock-slow`
- `mock-error`

请求进入后，ModelRouter 按 `model` 字段选择对应 mock backend。

当前 fallback 规则：

```text
mock-error -> mock-fast
```

只做一次 fallback，不会无限重试。

fallback 只针对 mock 后端错误。

这些情况不触发 fallback：

- 429：TokenBucket 限流。
- 503：AdmissionController 容量满。
- 504：queue/backend/stream idle timeout。

当前 fallback 不是熔断系统，也不是真实线上健康检查。

## 后续 C++ 设计

后续如果做 C++/Muduo，WorkerPool 会是真实线程池。

Python `Semaphore` 和 C++ `WorkerPool` 的语义相似：

- 都限制同时处理的请求数。
- 都需要有容量边界。
- 都要在满载时拒绝新请求。

但实现不同：

- Python 依赖协程调度。
- C++ WorkerPool 依赖线程和任务队列。

当前阶段不实现 C++。
