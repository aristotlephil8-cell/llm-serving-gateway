# curl 验证命令

## 启动服务

```powershell
python -m uvicorn python_mvp.main:app --reload --host 127.0.0.1 --port 8000
```

## 健康检查

```powershell
curl.exe http://127.0.0.1:8000/health
```

## 查看指标

```powershell
curl.exe http://127.0.0.1:8000/metrics
```

## 非流式请求

```powershell
curl.exe --% -s http://127.0.0.1:8000/v1/chat/completions -H "Content-Type: application/json" -d "{\"model\":\"mock-fast\",\"messages\":[{\"role\":\"user\",\"content\":\"hello\"}],\"stream\":false,\"max_tokens\":8}"
```

判断依据：

- 返回一个完整 JSON。
- `usage.completion_tokens` 等于请求的 `max_tokens`。
- `metrics.output_tokens` 等于请求的 `max_tokens`。
- `metrics.tokens_per_second_single_request` 大于 `0`。

## 流式请求

```powershell
curl.exe --% -N http://127.0.0.1:8000/v1/chat/completions -H "Content-Type: application/json" -d "{\"model\":\"mock-slow\",\"messages\":[{\"role\":\"user\",\"content\":\"hello\"}],\"stream\":true,\"max_tokens\":8}"
```

判断依据：

- 输出多段 `data: {...}`。
- 最后输出 `data: [DONE]`。
- 再查 `/metrics`，`avg_ttft_ms`、`avg_tpot_ms`、`tokens_per_second_single_request_avg` 大于 `0`。

## 客户端断连

```powershell
$bodyPath = Join-Path $env:TEMP "llm_gateway_cancel_body.json"
Set-Content -LiteralPath $bodyPath -Value '{"model":"mock-slow","messages":[{"role":"user","content":"cancel me"}],"stream":true,"max_tokens":100}'
curl.exe -N http://127.0.0.1:8000/v1/chat/completions -H "Content-Type: application/json" -d "@$bodyPath"
```

看到几个 chunk 后按 `Ctrl+C`，再执行：

```powershell
curl.exe http://127.0.0.1:8000/metrics
```

判断依据：

- `cancelled_count` 增加。
- `active_requests` 回到 `0`。
