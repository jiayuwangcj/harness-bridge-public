# 账户余额（usage 的可选返回字段）

沿用 `hb.agent.v1` 的 `usage` 只读操作、空参数和完整 Origin/Target/Workspace/Session 授权。稳定操作 ID 来自原管理请求；该操作没有写入副作用，失败后新调用方可重新读取最新值，不恢复或重跑工程 Agent。Hub 可选，直连相同。

响应保留已有 `rate_limits_available`、`native` 和 `usage` 字段，支持余额的适配器增加：

```json
{
  "balance": {
    "provider": "deepseek",
    "status": "available",
    "checked_at": "2026-11-11T04:00:00Z",
    "is_available": true,
    "balance_infos": [
      {"currency": "CNY", "total_balance": "12.34", "granted_balance": "2.34", "topped_up_balance": "10.00"}
    ]
  }
}
```

金额为上游十进制字符串；不同币种分别展示，不按价格推算 token，不与限额百分比混用。`is_available=false` 仍是成功读到余额，与读取失败不同。无余额能力时不返回 `balance`；有能力但读取失败返回 `provider`、`status: "unavailable"`、`checked_at`，省略金额与 `is_available`。不返回原始 HTTP 错误正文、密钥或异常 URL。

执行适配器通过可选 `port.BalanceReader` 组合账户适配器；协调核心和飞书显示层不按服务商名称分支。当前 DeepSeek 适配器只调用固定官方 HTTPS 端点，读取执行实例的私有密钥、不跟随重定向，1.5 秒超时、64 KiB 响应上限。HTTP GET 不涉及模型调用、配置更改或工程锁；无隐藏重试。DSH 的固定官方账户和 Claude Code 的官方端点自动启用，不凭模型别名猜测账户。
