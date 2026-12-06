# Go 飞书与 DSH 接入

## 认证和模型

DSH 是执行 Agent 的 Harness，可以通过 DeepSeek API Key 使用官方模型，不需要额外的 DSH 订阅。[官方 API-key 插件](https://github.com/deepseek-ai/deepseek-harness/blob/master/packages/llm/llm-deepseek-api-key/README.md)处理凭据及模型发现。调用费用由 DeepSeek API 账户承担；第三方订阅和对应密钥不与官方 Key 混用。

[官方模型表](https://api-docs.deepseek.com/quick_start/pricing/)在本次核对时将 `deepseek-flash` 映射到 **DeepSeek-V4.1-Flash-1017**。实际 API 名称是 `deepseek-flash`，不是自行拼接版本字符串。官方目录查询也返回该 ID；这是服务商管理的别名，后续版本映射可能变化，不能声称本地固定了服务商权重版本。

模型选择为 `{"provider":"deepseek-official","model":"deepseek-flash","reasoningEffort":"high"}`。凭据从 0600 的绝对路径普通文件读取，执行节点持有 Key；Hub 和飞书入口均不需要持有模型 Key。凭据不写入 Git、命令行或模型输入。

## 模块及调用约定

- `internal/frontend/feishu` 实现 `port.Frontend` 和 `DeliverySink`，官方 Go SDK 固定 `v3.12.2`，Channel SDK 固定 `v0.1.0`；使用边界见 [飞书扩展](FEISHU_EXTENSIONS.md)。长连接回调只完成归一化、授权和本地持久收件。正常任务、控制、入队回执和结果发送各有独立 worker。
- `internal/provider/dsh` 实现 `port.Provider`，能力为 `agent.dsh.turn.v1`；输入严格为 `{"text":"…"}`，控制为 `cancel` 或 `steer`（后者 payload 同样为 `{"text":"…"}`）。模型、Key、路径和执行限制均由主机配置决定。
- Go 通过私有 stdio 协议 `hb.dsh.stdio.v1` 驱动 `src/dsh-worker.ts`，[机器契约](../api/dsh-worker.schema.json)定义请求、控制、观察和结果。它使用锁定的 DSH `0.2.2-rc.1` 原生 Agent、AgentLoop、Session 和 JSONL；模型传输使用官方 DeepSeek 插件，未替换为裸聊天请求。
- `run` 含桥接 attempt、适配器计算的原生 session ID、主机解析的工作区及配置。执行中仍接收 `control`；`control` 回执只确认原生控制提交，实际终态取自原生 `turn/end`。子进程错误/超时为 unknown，保留资源认领，不自动重放。
- 原生 `request/header` 通过 `model` 帧和 `Invocation.Observe` 记录运行中实际模型；最终 `result` 来自原生事件，包括真实 usage。通用执行器持久保存观察，不按 Harness 名称分支。
- 每轮使用独立 Node 子进程；同一原生 session 的 JSONL 根目录持久保留。session ID 按 frontend/platform/app/tenant/kind/chat/thread/actor、逻辑 session、提供者及规范工作区计算。HB 的 session 是队列键，不是用户可指定的原生句柄。当前适配器不提供跨窗口/跨用户共享原生历史的绑定功能。
- 原生适配器在恢复前只读检查未结束 turn 和待消费 inbox。同 attempt 已有完整结束记录时只读取结果；未知活动不触发 `resume/followup`。Go 节点 journal 的 unknown 仍需人工核对，尚无管理员自动释放/原生对账接口。

## 配置及启动

准备 Node.js ≥24.9、Go 1.26.2，运行：

```sh
npm ci --ignore-scripts --no-audit --no-fund
npm run build
go build -o hb ./cmd/hb
```

将 [执行节点配置](../config/go-dsh-direct.example.json)和[飞书入口配置](../config/go-feishu.example.json)复制到各自的 0600 私有 JSON 文件。创建 0700 状态目录，替换所有示例路径/身份。节点凭据中的 token 与飞书 `token_file` 内容必须一致；飞书 route 与执行节点 grant 的 origin/target/workspace/session 必须逐项相同，每个用户单独授权。

```sh
./hb -config /absolute/private/node.json
./hb -config /absolute/private/feishu.json
```

须保存/迁移完整 `state_dir`：节点控制库、节点 journal、DSH 原生 JSONL、飞书收件/回执/投递记录分别保留。不能仅迁移中心 PostgreSQL 后删除这些目录。多实例不得共用同一个私有状态目录，配置的规范工作区资源 ID 必须一致。

飞书后台需创建**本工程自建应用**、启用机器人、开启长连接订阅 `im.message.receive_v1`，授予接收目标消息和以机器人身份回复消息的权限并完成版本发布/租户授权。具体接收范围按飞书审批配置；群连续对话并不能绕过平台消息权限。应用密钥、机器人 open_id、允许的租户、群/私聊、话题和用户全部放私有配置。未使用其他工程的飞书凭据，也未向任何真实聊天发送测试消息。

## 飞书后台接入顺序

建议先以 linux-node 为入口部署位置，先验收个人私聊，再添加一个专用测试群。linux-node 出站访问飞书即可：[长连接模式](https://open.feishu.cn/document/ukTMukTMukTM/uYDNxYjL2QTM24iN0EjN/event-subscription-configure-)不要求公网 IP、域名或内网穿透，后续 Hub/节点专网独立配置。

1. 在 [开发者后台](https://open.feishu.cn/app)创建本工程的企业自建应用（例如 Harness Bridge），在应用能力中启用机器人。
2. 在权限管理选择**应用身份**权限：`im:message.p2p_msg:readonly`（接收私聊）、`im:message.group_at_msg:readonly`（接收群内 @）、`im:message:send_as_bot`（机器人回复）。当前文本接入无需申请通讯录或文件下载权限。[接收消息契约](https://open.feishu.cn/document/uAjLw4CM/ukTMukTMukTM/reference/im-v1/message/events/receive)与[回复接口](https://open.feishu.cn/document/uAjLw4CM/ukTMukTMukTM/reference/im-v1/message/reply)说明相应权限。
3. 从凭证与基础信息页面取得 App ID / App Secret，存入选定主机的 0600 私有文件；向协作者提供文件路径，不把 Secret 粘贴到聊天或仓库。协作者据此准备私有运行配置并建立联调连接。当前生产适配器要求完整白名单；身份尚未确定时，需先进行隔离的身份核对，不开放任意用户调用模型。
4. 客户端在线后，在事件与回调 → 事件配置中选择**使用长连接接收事件**并保存，再添加**接收消息 v2.0**（事件标识 `im.message.receive_v1`）。若提示应用未建立长连接，先检查客户端连接；按官方要求必须有在线连接才能保存。此次只配置消息事件，不要求配置卡片交互回调。
5. 创建版本并发布，设置应用可用范围至少包含测试用户，按租户要求完成管理员审批。以后变更权限/事件/可用范围，也需确认变更已发布生效。
6. 搜索机器人并打开私聊，按联调安排发送一条无敏感信息的测试文本。核对租户、发送者 open_id、chat_id；机器人自身 open_id 可通过[获取机器人信息](https://open.feishu.cn/document/client-docs/bot-v3/obtain-bot-info)取得。协作者将确切身份写入入口 routes 和节点 grants 后重启生效；不自动放行未知身份。
7. 验收入队回执、模型回复、`/status 任务ID`、`/stop 任务ID`。随后将机器人加入专用测试群，另行登记群/话题白名单，先以 @ 触发验收。免 @ 连续话题需要额外取得群消息接收权限并发布，仅设置 `continuous` 不足以让飞书推送未授权的消息。

### 无模型调用的身份接收器

`cmd/hb-feishu-setup` 是隔离的接入辅助工具，不是机器人管理层。它没有 TaskClient、模型和发送接口，不写 routes/grants，也不激活采集到的身份。只将本应用用户消息的 frontend/platform/app/tenant/kind/chat/thread/actor 写入 0600 私有 `status.json`（目录 0700），不记录消息正文、消息 ID 或 Secret。候选身份去重、最多 64 条，人工确认后才可用于配置白名单。

```sh
go build -o hb-feishu-setup ./cmd/hb-feishu-setup
./hb-feishu-setup -credentials /absolute/private/feishu-app.json \
  -state /absolute/private/feishu-setup -frontend feishu-main
```

凭据文件格式为私有 JSON `{"app_id":"…","app_secret":"…"}`，权限 0600。连接状态由官方 SDK 生命周期回调更新，不以进程存活代替连接成功；错误仅记录脱敏错误码。测试覆盖只采身份、去重/恢复、应用与租户核验及私有文件权限，不读取真实凭据。

## 当前用户操作

在授权私聊可直接发送文本；在群里须 @ 本机器人，或在配置了 `continuous: true` 的明确授权话题内发言。优先用 `thread_id`，没有时用 `root_id`；绝不使用 `parent_id` 充当稳定话题 ID。路由不匹配、其他用户或机器人消息均不进入模型。

任务入队会收到任务 ID。当前 Go 入口支持：

```text
/stop 任务ID
/steer 任务ID 补充方向
/status 任务ID
```

控制必须匹配同一来源、用户、配置 session、目标和工作区。入队、控制提交、真实执行终态、飞书确认送达分别记录。结果回复原始消息/话题；长文本按 UTF-8 字节拆分卡片并转义 @ 标签。投递 UUID 稳定且本地持久去重；飞书 UUID 去重仅一小时，无法确认送达的记录超过 55 分钟停止自动重试，等待人工核对。模型不会因此重跑。

## 验证与限制

自动测试不读取真实 Key，不调用模型、不发送真实消息：

```sh
go vet ./...
go test -race ./...
npm run check
npm test
```

`internal/frontend/feishu/feishu_test.go` 覆盖官方 SDK dispatcher/回复 HTTP 契约、身份/@/话题、离线持久收件、控制隔离、撤销授权、投递失败/稳定 UUID/重启和去重期限。`internal/provider/dsh/dsh_test.go` 验证 Go IPC、运行模型观察、进程故障和及时控制。`tests/dsh-worker.test.ts` 使用实际 DSH 内核/磁盘，仅替换远端模型，验证原生恢复不重推理及取消。

接入阶段回归（扩展新增后的结果见 [飞书扩展](FEISHU_EXTENSIONS.md)）：Go **39 项测试/子测试通过**，包含真实 linux-node PostgreSQL 的独立临时 schema 和 `-race -count=1`，0 跳过、0 失败；Node **22/22 通过**。`go vet`、TypeScript 类型检查、本机和 Linux amd64 构建通过。没有读取或改动其他应用数据库，远程 CI 尚未运行。

手动真实探针会产生一次短小的**付费推理**，不接触飞书；它不属于 CI 自动测试：

```sh
python3 scripts/probe-dsh.py --binary ./hb \
  --key-file /absolute/private/deepseek-api-key \
  --evidence-dir /absolute/private/new-probe-directory
```

当前支持文本与配置授权的官方 CLI 读取工具/按需官方 skills，见 [飞书扩展](FEISHU_EXTENSIONS.md)。仍没有文件/Shell 工具、完整编程权限/沙箱、权限问答或附件能力。Go 飞书入口暂不支持 POC 的聊天端 `/model`、绑定管理、热加载、暂停恢复等命令；模型由主机配置决定，下轮才选择。真实私聊已确认一次执行/投递；完整飞书权限/重连/卡片显示、完整工具生命周期、Hub 下真实异构双向委派、完整生产监控、升级迁移和回滚仍未验收，不能标记正式发布。

DSH 原生插件及 bundle 可按完整来源显式授权，支持市场搜索、npm 精确版本安装、后续轮次加载和新 agent 恢复，见 [DSH_PLUGINS.md](DSH_PLUGINS.md)。上文早期 POC 的工具缺口不再代表已配置插件的 Go Provider 能力；未启用插件时保持原限制。
