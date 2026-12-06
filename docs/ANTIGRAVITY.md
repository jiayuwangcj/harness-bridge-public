# Antigravity (`agy`) 接入

适配器支持文本任务、原生日志导出和只读管理。

## CLI 与登录

官方安装脚本 `https://antigravity.google/cli/install.sh` 安装 `agy` 到 `~/.local/bin/agy`，当前版本 **1.5.19**（linux/arm64）。首次登录使用 `agy` 交互完成 Google Sign-In，凭据落在 `~/.config/antigravity/credential-user-scope`（0600），**不依赖环境变量**；绝对路径和干净环境均可执行 `agy models`。`~/.local/bin` 是否在 PATH 只影响命令名，不影响登录或 provider。

`agy` 没有 `usage`/`quota` 子命令，无法从 CLI 读取剩余周配额；官方免费个人层有容量受限的 agent 周配额，具体剩余量以账户页面为准。一次最小真实请求（`gemini-3.8-flash-low`，输出 `OK`）确认当前账户额度可用。

## Provider

worker-example 节点新增 provider：

```json
{"kind":"antigravity","options":{"id":"antigravity-worker-example","binary":"/home/bridge/.local/bin/agy","state_dir":"/home/bridge/service/harness-bridge/worker-example/state/antigravity","timeout_seconds":86400,"model":{"model":"gemini-3.8-flash-low","effort":"low"},"resources":[{"id":"agy-worker-example-account","units":1}]}}
```

节点 pool 增加 `agy-worker-example-account`（capacity 1）。capability 为 `agent.antigravity.turn.v1`。Provider 直接调用 `agy --print <prompt> --output-format stream-json --dangerously-skip-permissions`，在绑定工作目录执行；从 `init`/`step_update`/`result` 事件读取 conversation_id、活动、最终文本和 usage；流式 text_delta 仅在 agent_response 且具有 step_index 时合并为单卡预览，不单独投递；完整 response 原样保留换行与字面量转义，使用 `--conversation` 续接同一逻辑会话。Provider 在创建时以 5 秒期限检查 `agy --version`，不按版本字符串拒绝更新；状态/模型/usage 由只读管理动作提供。

`SupportsContext() == true`：交接进来的上下文通过 `Invocation.Prompt` 进入 agy 的 prompt。
`ContextExporter` 从授权映射指定的原生 `transcript_full.jsonl` 离线读取完整可观察历史，
现在 `export=true`，可沿现有交接流程切回 CC/Codex，不需要旧模型额度或重新执行工具。
普通 transcript 会截断工具结果，不能作为完整历史的替代；full 缺失或格式不符时明确报错。
默认目录和来源隔离约束见 [适配器规则](../internal/provider/antigravity/README.md)。

### 限制

- 仅文本任务；图片/文件输入明确返回 `antigravity_attachments_unsupported`，不静默丢弃。
- 尚未桥接 HB 宿主工具（`conversation_group`、botfather、artifacts、cluster 等）；agy 使用自身原生 shell/file/browser 工具。
- 单次 prompt 上限 256 KiB；长历史读取工具尚未接入，长交接上下文不能保证完整进入模型。
- 会话选择器和细粒度额度暂不支持；`/models`、`status`、`/usage` 的 provider 部分可用。
- 模型和额度属于 Antigravity 账户；HB 只透传，不伪造余额或免费额度。

## Target 与切换

托管机器人 owner targets 增加：

```json
{"id":"agy","target":{"node":"worker-example","provider":"antigravity-worker-example","capability":"agent.antigravity.turn.v1"},"workspaces":["harness-bridge","project-example","workspace"]}
```

`agentAlias` 将 capability 映射为 `agy`，所以 `/agent` 列表显示 `agy · worker-example`，可直接 `/agent agy`。绑定工程后仍只允许同一工作副本的 Agent；切换会走现有历史交接，目标 `context_info.receive=true`，完成前不派发后续任务。切换前必须没有运行中/待核对任务；`/handoff` 查看进度。`agy` 同样支持离线导出交接。

## 2026-11-29 验证

- Provider 单元/竞态测试覆盖：会话落盘和 `--conversation` 续接、重复 attempt 不重跑、附件拒绝、status/models/model/reset；`go test -race` 通过。
- 真实 provider smoke：`state=succeeded`，模型 `gemini-3.8-flash-low`，输出 `OK`，usage 解析成功（输入/输出/缓存/总计）。
