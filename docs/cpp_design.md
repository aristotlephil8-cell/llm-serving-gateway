# C++ / Muduo 版本设计

## 当前状态

本文只写 C++ / Muduo 版本设计，不表示仓库已经实现 C++ 代码。

当前已经完成的是 Python/FastAPI MVP。C++ 版的目标是复用 Python 版已经验证过的网关语义，再用 Muduo 的事件循环、连接管理和线程池重新实现。

## 入口链路

计划入口顺序保持和 Python 版一致：

```text
RateLimiter -> AdmissionController -> WorkerPool -> ModelRouter -> mock/backend task -> SSEWriter / JSON response
```

原则：

- EventLoop 线程只做连接、解析、分发和回写调度。
- EventLoop 线程不能执行阻塞任务。
- 后端生成、耗时计算、等待任务都放到 WorkerPool 或 timer 回调里处理。
- stream 和 non-stream 共用入口治理语义，但响应方式不同。

## 模块设计

### 1. ChatCompletionHandler

职责：

- 处理 `POST /v1/chat/completions`。
- 解析 Chat Completions 风格请求。
- 创建 `RequestContext`。
- 按固定顺序调用 `RateLimiter`、`AdmissionController`、`WorkerPool`、`ModelRouter`。
- 根据 `stream` 字段选择 JSON 一次性返回或 SSE 流式返回。

不做：

- 不在 EventLoop 线程里生成 token。
- 不直接持有复杂后端状态。
- 不实现模型推理。

### 2. SSEWriter

职责：

- 管理 `text/event-stream` 响应。
- 将 token 包装成 SSE `data:` chunk。
- 正常结束时发送 `data: [DONE]`。
- 错误发生在流开始后时，发送 SSE error event。

SSE 长连接管理：

- 每个 stream 请求绑定一个 `TcpConnectionPtr` 的弱引用或安全引用。
- 写入前检查连接是否仍然存在。
- 如果连接高水位或不可写，需要暂停或丢弃后续写入，具体策略后续实现时再定。
- SSEWriter 只负责网关输出，不负责后端推理。

示例：

```text
data: {"id":"chatcmpl-mock-...","choices":[{"delta":{"content":"hello_1 "}}]}

data: [DONE]
```

### 3. RequestContext

职责：

- 保存单个请求的生命周期状态。
- 保存请求 ID、model、stream、max_tokens、开始时间。
- 保存 TTFT、TPOT、输出 token 数、最后 token 时间。
- 持有 `CancellationToken`。
- 持有 AdmissionController 的 slot，确保成功、失败、取消路径都能释放。

建议字段：

- `request_id`
- `model`
- `stream`
- `max_tokens`
- `request_start_time`
- `first_token_time`
- `last_token_time`
- `output_tokens`
- `tpot_samples`
- `cancellation_token`
- `admission_slot`

### 4. AdmissionController

职责：

- 控制“处理中 + 等待中”的总容量。
- 超过容量时返回 `503 queue_overloaded`。
- 记录 `queue_wait_ms`。

Python 版用 `asyncio.Semaphore` 做协作式并发限制。

C++ 版不应照搬 Semaphore 的实现。C++ 版可以用：

- 原子计数记录当前总容量。
- mutex + 条件变量管理等待队列。
- 或直接把等待任务放入有界队列。

语义要保持一致：

- `max_concurrency`：同时执行的请求数。
- `max_queue_size`：处理中 + 等待中的请求总数。
- 超过容量返回 `503`。

### 5. WorkerPool

职责：

- 承接不能在 EventLoop 线程里执行的任务。
- 执行 mock/backend token 生成任务。
- 支持任务取消检查。
- 和 TimeoutManager 配合处理超时。

Python 版 Semaphore 是协作式并发限制，依赖事件循环调度。

C++ WorkerPool 是真实 OS 线程池。每个 worker 是操作系统线程，任务运行时会占用线程资源。

两者语义相似：

- 都限制同时处理的请求量。
- 都需要容量边界。
- 都要在成功、失败、取消路径释放许可。

实现不同：

- Python 版主要处理协程调度。
- C++ 版要处理线程安全、任务队列、锁、条件变量、线程退出和取消可见性。

### 6. ModelRouter

职责：

- 根据 `model` 字段选择后端。
- 支持 `mock-fast`、`mock-slow`、`mock-error` 的语义。
- 支持一次 fallback：`mock-error -> mock-fast`。
- 只针对后端错误 fallback。

不触发 fallback 的情况：

- `429 rate_limited`
- `503 queue_overloaded`
- `504 timeout`
- 客户端取消

C++ 版可以复用 Python 版的路由语义，但需要重写接口和错误类型。

### 7. RateLimiter

职责：

- 实现 TokenBucket。
- 在入口最前面执行。
- 被限流时返回 `429 rate_limited` 和 `Retry-After`。

设计要点：

- 使用惰性 refill，不开后台定时器。
- 令牌数和上次 refill 时间需要线程安全。
- 高频路径可以用 mutex 先实现，后续再评估原子或分片桶。

限流必须早于 AdmissionController，避免被限流的请求占用队列容量。

### 8. TimeoutManager

职责：

- 管理 queue timeout。
- 管理 non-stream backend timeout。
- 管理 stream idle timeout。

Muduo 里可以使用 EventLoop 的 timer 机制：

- 请求入队时注册 queue timeout。
- non-stream 后端任务开始后注册 backend timeout。
- stream 每发出一个 token 后刷新 idle timeout。

处理方式：

- non-stream 超时前未返回 body，可以返回 `504`。
- stream 已经开始后不能改 HTTP 状态码，只能发送 SSE error event。
- timeout 触发后要设置 `CancellationToken`，让后端任务停止继续生成。

### 9. MetricsRegistry

职责：

- 记录请求数、成功数、错误数、取消数。
- 记录 active requests、queue size、rejected count。
- 记录 TTFT、TPOT、latency、tokens/s。
- 记录 route error、failover、timeout、rate limited。

减少锁竞争的思路：

- 计数类指标使用 `std::atomic`。
- 延迟样本使用分片 ring buffer，减少单锁竞争。
- 每个 worker 线程可以维护本地样本，定期合并到全局快照。
- `/metrics` 读取时做快照，不长时间持有写路径锁。

p99 仍然使用有界窗口的近似统计，不保存无限历史。

### 10. CancellationToken

职责：

- 表示请求是否已经取消。
- 被客户端断连、timeout 或上游取消触发。
- 后端生成循环定期检查 token。

客户端断连处理：

- Muduo 连接关闭回调里找到对应 `RequestContext`。
- 设置 `CancellationToken.cancel()`。
- 通知 WorkerPool 中的任务停止继续生成。
- 更新 `cancelled_count`。
- 释放 AdmissionController slot。

mock backend 可以在每次生成 token 前检查取消状态。真实后端接入时，还需要确认下游 SDK 或推理引擎是否支持取消。

## C++ 中的指标统计

### TTFT

请求进入 `ChatCompletionHandler` 时记录 `request_start_time`。

第一个 token 准备通过 `SSEWriter` 发出时记录：

```text
ttft_ms = first_token_time - request_start_time
```

### TPOT

TPOT 不包含首 token。

从第二个 token 开始记录相邻 token 间隔：

```text
token2_time - token1_time
token3_time - token2_time
token4_time - token3_time
```

首 token 等待时间只属于 TTFT。

### tokens/s

保留两个口径：

- 单请求 tokens/s：本次输出 token 数 / 本次请求总耗时。
- 服务聚合 tokens/s：进程启动以来输出 token 总数 / 进程运行时间。

这些指标如果仍使用 mock backend，只能代表 mock 节奏，不能代表真实模型 decode 性能。

## 内存池边界

如果 C++ 版后续接入内存池，只能说它用于优化网关侧对象和 buffer 分配，例如：

- `RequestContext`
- SSE 输出 buffer
- JSON 临时对象
- 小块任务对象

不能说它优化 KV Cache。

KV Cache 属于模型推理引擎内部状态。当前项目不实现真实推理引擎，也不管理 KV Cache。

## 可复用的 Python 语义

可以复用：

- 请求入口顺序。
- 429 / 503 / 504 的语义。
- stream 和 non-stream 的响应口径。
- TTFT / TPOT / tokens/s 指标定义。
- TokenBucket 的惰性 refill 思路。
- AdmissionController 的容量语义。
- ModelRouter 的一次 fallback 语义。
- 客户端断连后取消下游任务的目标。
- p99 使用有界窗口近似统计。

必须重写：

- HTTP 连接管理。
- SSE 长连接写入。
- WorkerPool 和任务队列。
- 定时器和 timeout 机制。
- 锁、原子变量、ring buffer。
- CancellationToken 和任务取消传播。
- MetricsRegistry 的线程安全实现。
- JSON 解析和响应编码。

## 不做的事

当前 C++ 设计不包含：

- 真实大模型推理。
- vLLM / Triton / TensorRT / CUDA 接入。
- KV Cache 管理。
- 分布式队列。
- 生产级高可用设计。
- 熔断系统。

这些内容如果后续要做，需要单独设计和验证。
