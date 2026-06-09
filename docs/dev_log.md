# 开发记录

## Step 1 回顾

完成 Python/FastAPI MVP。

已实现：

- `/health`
- `/metrics`
- `/v1/chat/completions`
- `stream=false` 完整 JSON 返回
- `stream=true` SSE 流式返回
- mock backend：`mock-fast`、`mock-slow`、`mock-error`
- TTFT、TPOT、tokens/s 统计
- 客户端断连检测和取消计数

这一阶段的重点是把 LLM Gateway 的流式输出和指标口径跑通。mock 指标只代表生成器节奏，不代表真实模型性能。

## Step 2 回顾

补充压测脚本和压测说明。

已实现：

- `benchmark/bench_non_stream.py`
- `benchmark/bench_stream.py`
- `benchmark/results/` 目录
- JSON 格式结果输出
- `docs/benchmark.md`

非流式脚本统计 QPS 和请求延迟分位数。

流式脚本单独统计 TTFT、TPOT 和 tokens/s，不用 `wrk` 直接测 SSE token 间隔。

当前压测是裸基线。后续如果加入队列、限流、超时，都应该和这份基线对比。
