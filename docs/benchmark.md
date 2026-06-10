# 压测说明

## 原则

压测脚本只输出 JSON。

没有实际运行出的结果，一律写“待运行”。不要手写数字，不要把 mock 结果写成简历量化成果。

## 基础脚本

非流式：

```powershell
python benchmark/bench_non_stream.py --concurrency 8 --total-requests 100 --model mock-fast --max-tokens 32
```

流式：

```powershell
python benchmark/bench_stream.py --concurrency 8 --total-requests 100 --model mock-slow --max-tokens 32
```

两个脚本都会统计：

- `status_2xx`
- `status_429`
- `status_503`
- `status_504`
- `sse_error_count`
- `avg_latency_ms`
- `p99_latency_ms`
- `avg_ttft_ms`
- `p99_ttft_ms`
- `avg_tpot_ms`
- `p99_tpot_ms`
- `tokens_per_second`

`stream=false` 没有 TTFT/TPOT，相关字段为 `0`。

## baseline 怎么跑

先启动默认服务：

```powershell
python -m uvicorn python_mvp.main:app --host 127.0.0.1 --port 8000
```

再运行：

```powershell
python benchmark/run_baseline.py --concurrency 8 --total-requests 100 --max-tokens 32
```

包含三组：

- `mock-fast` non-stream
- `mock-fast` stream
- `mock-slow` stream

用途：记录裸基线。后续改队列、限流、超时、路由后，都可以和它对比。

## overload 怎么跑

直接运行：

```powershell
python benchmark/run_overload.py
```

脚本会临时启动本地服务，分别使用小配置触发：

- 429：小 TokenBucket。
- 503：小 `max_concurrency` 和小 `max_queue_size`。
- 504：小 `backend_timeout_ms`。
- SSE error：小 `stream_idle_timeout_ms`。

用途：验证治理路径，而不是测真实模型性能。

## failover 怎么跑

先启动默认服务：

```powershell
python -m uvicorn python_mvp.main:app --host 127.0.0.1 --port 8000
```

再运行：

```powershell
python benchmark/run_failover.py --max-attempts 30 --max-tokens 8
```

脚本请求 `mock-error`，观察是否 fallback 到 `mock-fast`，并记录 `route_failover_count` 的变化。

`mock-error` 是随机失败。如果一次没触发 fallback，可以增加 `--max-attempts`。

## 状态码含义

`2xx`：请求成功完成。

`429`：TokenBucket 限流，通常带 `Retry-After`。

`503`：AdmissionController 容量满，返回 `queue_overloaded`。

`504`：timeout，包括 queue timeout 或 backend timeout。

`SSE error`：流式请求已经返回 HTTP 200，后续只能用 SSE error event 表示错误，例如 `stream_idle_timeout`。

## 结果记录

结果 JSON 默认写入 `benchmark/results/`。

仓库不提交压测 JSON。正式结果没有跑出来前，文档里写：

```text
待运行
```
