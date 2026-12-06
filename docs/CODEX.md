# Codex 执行节点与行为对标

## 调用链与接口

```mermaid
flowchart LR
  F[飞书入口与 botfather] -->|HTTPS · 指定目标| H[可选 linux-node Hub]
  H --- P[(PostgreSQL)]
  D[linux-node DSH 节点] -->|主动 WSS 连接| H
  O[worker-example Codex 节点] -->|主动 WSS 连接| H
  O --> A[独立 Codex app-server]
  A --> N[原生 Agent · Shell · 文件 · skills · MCP]
```

核心依赖 `port.Provider`，管理面依赖可选 `port.AgentManager`，调用约定为 `hb.agent.v1`。`POST /v1/agent` 经相同身份、租户、聊天/话题、操作者、工作区与目标授权后转发。节点发布 `Provider.management` 声明能力；未知能力返回 unsupported，不通过平台名或模型名分支模拟。管理请求和活动控制不等待推理结束。

`direct` 保持独立可用：本机 SQLite、同一 Provider 和管理接口，不依赖 Hub 或 PostgreSQL。集群额外启用节点连接、中心调度和跨节点资源约束。关闭 Hub 后不能继续宣称有集群能力。

## Codex 原生契约

以 **0.167.0** 为验证基线，启动 `codex app-server --listen stdio://`；不嵌套 `codex exec`。启动时临时启动 app-server，检查 `initialize` 和只读 `model/list` 基本功能：缺失方法返回 unsupported；其他版本不因 `codex --version` 字符串被拒绝，版本只作诊断。使用原生 `thread/start`、`thread/resume`、`thread/read`、`turn/start`、`turn/steer`、`turn/interrupt`、`model/list`、`account/rateLimits/read`。模型目录、推理强度和限额来自实际响应，目录不代表账户使用权或余额。

线程由 HB 私有注册表拥有，使用当前普通用户已有 Codex 登录；不读取或接管 行为参考项目 的会话映射。原生 Shell/文件/skills/MCP 依当前 Codex 配置及工作区权限执行，不能据此认定某个外部 MCP 已授权。默认 `danger-full-access`、`approvalPolicy=never`，在显式绑定的目录执行，等同 `codex --yolo`；不从远程聊天批准提权。原生问题返回空答案、MCP elicitation 拒绝，与所检查基准行为一致，不能宣称已有问答卡片。

宿主工具通过 experimental dynamicTools 注册，调用时重新绑定真实任务、attempt 和来源。0.167.0 的 thread/resume 不支持重新声明 dynamicTools；工具声明变化时保留旧历史、明确要求 `/reset`，不偷偷换线程。卡片和机器人管理使用独立来源绑定工具及 HTTPS 网关；飞书应用密钥保留在 linux-node。

在提交原生 turn 前写入稳定 clientUserMessageId；丢失确认后仅通过 thread/read 的 userMessage.clientId 对账。未知活动保持 unknown 和资源占用，不重新提交。额度暂停仅接受原生 usageLimitExceeded/rateLimitExceeded，保留同一会话，等待显式 resume 或真实限额窗口恢复，再发送检查进度的续作指令。投递失败永远不触发续作。进程重启后未完成活动需要核对，不假装能无损接回任意原生活动。

## 聊天入口

17 个基准入口全部有实现或如实占位，逐项见 [PARITY.md](PARITY.md)。额外提供：

- `/agent` 查看当前工程可用的 Agent，`/agent cx` 选择 Codex、`/agent cc` 选择 Claude Code；`agy` 已接入 worker-example Antigravity provider/target（见 [ANTIGRAVITY.md](ANTIGRAVITY.md)），`cu` 仍需配置对应目标。完整 target ID 和 `/target default` 仍兼容。绑定工程后只切换同一工作副本的 Agent，节点由工程绑定唯一确定；存在未结束/待核对任务时拒绝切换。每个目标独立持久会话，DSH 历史保留。
- `/history [1..100] 任务` 显式读取当前授权聊天或真实话题内较早消息；默认 20 条。历史作为不可信上下文，不包含下载后的附件内容。目前单次 API 页最多 100 条，过滤后可能少于请求数量，不声称完整导出历史。
- 图片 PNG/JPEG/WEBP 和普通文件均最多 20 MiB。使用飞书认证资源下载，按 64 KiB 分块传输、SHA256 验证，节点生成来源/会话/工作区绑定引用。图片还须模型目录声明 image 输入；不支持时明确拒绝，不悄悄只提交文字。附件缓存尚无自动过期清理，应随私有状态备份和管理。
- 状态卡展示排队、运行、额度暂停、实际模型、commentary 和终态；独立工作者每 30 秒刷新。最终结果走持久 outbox，状态卡自身不是结果送达确认。长回复按 UTF-8、段落和普通 Markdown 链接分段，普通代码围栏补闭合/重开；极端超长链接/围栏退回字节界限，不保证所有 Markdown 方言。
- `card_actions=true` 仅在飞书后台已订阅 `card.action.trigger` 后启用按钮；默认关闭。运行状态卡只显示“停止”。发送新内容后，独立确认卡展示完整原文、原任务和工作目录，确认后才追加；见 [SUPPLEMENTS.md](PARITY.md)。停止回调验证应用、操作者、租户、聊天、消息、任务 attempt、授权和 24 小时有效期；只先持久受理，不把受理说成停止成功。补充确认有效期为 30 分钟，文本控制始终可用。
- 群 `/topic 工作区代号` 需要根路由与 Hub grant 同时显式允许 `allow_topics`，只使用平台返回的真实 thread_id。飞书群话题沿用群可见性，不等同 Discord 私人话题；普通引用的 root_id 不作为话题 ID。动态话题尚未真实群联调。

设置变更与任务入队按同来源收件顺序处理，停止/查询仍独立。默认 `sessions` 只访问 HB 自有历史。启用[会话选择](SESSION_SELECTION.md)并在节点显式授权后，可发现当前目录的外部 Codex 对话，由用户选择后作为历史快照继承到 HB 独立上下文；不读取其他桥接器私有映射或修改原会话。`bind` 校验工作区、授权、原生活动和空闲状态，保留目标模型；`reset` 保留原生历史。管理变更持久记录操作 ID，丢失确认后不重复 reset。

## 普通用户部署

worker-example 服务目录 `~/service/harness-bridge/worker-example`，unit 为 `harness-bridge-worker.service`，使用 `systemctl --user`。程序、配置、节点日志、Codex 注册表、附件和工作区分别位于该目录下，凭据 0600、目录 0700。登录仍使用当前用户原生 Codex 认证，不搬入 root。工作区只能由主机白名单指定，聊天不能传入任意主机路径。

迁移前停止入口、核对无活动和待投递结果，再停旧节点并备份应用及数据库。`hb-migrate -apply -source ... -dsn-file ... -report ...` 只接受已停机且 WAL 已 checkpoint 的私有 SQLite、空目标 PostgreSQL，保留 task ID、attempt、结果和 ACK。源以 immutable 只读打开，存在非空 WAL 则拒绝，避免遗漏未 checkpoint 数据。先保留包含 WAL 的完整备份，确认旧进程停止后执行离线 `PRAGMA wal_checkpoint(TRUNCATE)`，再运行迁移。原库和备份保留。不能在新 Hub 已接受任务后直接恢复旧控制库覆盖新进展。

## 验证边界

- 自动化：完整 `go test -race -count=1 ./...`，155 项通过；包含 PostgreSQL 和 SQLite、跨节点管理/断线、停止/steer/额度继续、未知状态不重放、管理幂等、来源绑定附件、目标选择、历史过滤、话题持久化、状态回调和 TLS CA 校验。`go vet ./...` 通过。
- 真实原生探针：独立 HB 状态，gpt-6.1-sol 成功调用一次宿主工具，创建并读取指定测试文件，返回预期标记。没有发送真实聊天消息或使用 行为参考项目 状态。
- 待真实验收：飞书 Codex 普通任务/控制、图片与文件、手机/桌面长卡片、真实群话题、已订阅的卡片回调、真实额度恢复及外网漫游；未完成这些验收前不称全量功能发布完成。Discord 新入口本次未实现，保留原实例不变。

## 显式工作路径

工作路径必须明确选择且可切换；Codex 使用该 cwd、无沙箱及无需审批语义，普通用户运行。绑定、工作区白名单和调用字段见 [WORKSPACES.md](WORKSPACES.md)。

## 当前使用步骤

1. 在已配置的机器人私聊中发送 `/agent`，再发送 `/agent cx`（Codex）或 `/agent cc`（Claude Code）。没有替用户切换默认目标；原目标仍为 DSH，`/target default` 可返回。
2. 发送 `/workspaces` 查看实际路径，使用 `/workspace harness-bridge` 或 `/workspace assistant` 显式绑定；`/workspace` 可查看当前目录。未绑定不入队。
3. 发送 `/models` 查看当前原生目录，必要时 `/model 模型 [推理强度]`；`/status` 显示下一轮与实际运行模型。
4. 发送普通任务。用 `/ps`、`/stop`、`/steer 新方向` 控制；额度暂停时 `/resume`。用 `/sessions`、`/bind`、`/reset` 管理 HB 自有上下文。
5. 接着验收实际飞书附件、长卡片和控制。卡片按钮需先在应用后台配置回调订阅并在配置中启用；不要提前开启。

完整示例：[节点配置](../config/go-codex-node.example.json)、[Provider 配置](../config/go-codex.example.json)、[用户服务](../deploy/runtime/harness-bridge-worker.service.example)。

原生参考：[OpenAI Codex app-server](https://learn.chatgpt.com/docs/app-server)。协议以本机锁定 CLI 生成的 experimental schema 和探针为准。
