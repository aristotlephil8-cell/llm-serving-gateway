# 压测说明

## 目的

当前压测只做裸基线。后续加 RequestQueue、限流、超时后，都要和这份基线对比。

本项目不提交伪造结果。没有实际运行脚本时，结果状态就是：待运行。

## 非流式压测

`stream=false` 是普通 HTTP JSON 请求，可以用脚本测，也可以用 `wrk` 这类 HTTP 压测工具测。

原因很简单：请求结束时才返回完整响应，只需要统计状态码、总耗时、QPS 和延迟分位数。

本仓库提供脚本：

```powershell
python benchmark/bench_non_stream.py --concurrency 8 --requests 100 --model mock-fast --max-tokens 32
```

输出 JSON，默认写入 `benchmark/results/`。

核心指标：

- `total_requests`
- `success_count`
- `error_count`
- `qps`
- `avg_latency_ms`
- `p50_latency_ms`
- `p90_latency_ms`
- `p99_latency_ms`

## 流式压测

`stream=true` 是 SSE 流式响应，不建议用 `wrk` 直接判断 TTFT 和 TPOT。

原因：

- `wrk` 更适合统计整个 HTTP 请求的完成耗时。
- SSE 的关键点在每个 chunk 到达的时间。
- TTFT 要看第一个 token chunk。
- TPOT 要看第 2 个 token 开始的相邻 token 间隔。
- 如果只看请求总耗时，会把首 token、后续 token、网络 flush 都混在一起。

本仓库提供脚本：

```powershell
python benchmark/bench_stream.py --concurrency 8 --requests 100 --model mock-slow --max-tokens 32
```

输出 JSON，默认写入 `benchmark/results/`。

核心指标：

- `success_count`
- `error_count`
- `avg_ttft_ms`
- `p50_ttft_ms`
- `p90_ttft_ms`
- `p99_ttft_ms`
- `avg_tpot_ms`
- `p99_tpot_ms`
- `tokens_per_second`

## 结果记录

建议每次压测后把 JSON 文件名写清楚，例如：

```text
benchmark/results/non_stream_待运行.json
benchmark/results/stream_待运行.json
```

正式结果需要真实运行脚本后再记录，不手写数字。
