# Go 集群框架：接口、调用与扩展约定

新增 [Claude Code Provider](CLAUDE_CODE.md) 使用相同端口与资源锁。新增 Codex Provider、`hb.agent.v1` 管理接口、TLS 跨节点查询与实际 linux-node/worker-example 部署见 [CODEX.md](CODEX.md)。原有直连模式继续独立可用。[会话发现与选择](SESSION_SELECTION.md)是可选管理扩展，核心不按提供者名称分支。

状态：首版框架已实现，使用示例计算能力和测试 Agent 验证。后续已接入 Go 飞书入口和 DSH 原生 Provider，DSH 真实推理通过；飞书真实连接、Discord/Codex/豆包、完整工程管理和人工对账尚未完成。接入约定及独立验证见 [FEISHU_DSH.md](FEISHU_DSH.md)。原 POC 状态未迁移或共享。日期：2026-11-07。

## 模块与多对多关系

```text
多个聊天适配器 / API 调用方 / 节点内的父 Agent
                  │ port.TaskClient
        pkg/client 或 coordinator.BoundClient
                  │
       coordinator.Service + Policy
                  │ Repository 原子领域操作
           PostgreSQL / 独立 SQLite
                  │
      NodeLink 长连接 / Direct Runner
                  │ port.Execution
           Node Executor + Journal
                  │ registry.Providers
       多个 Provider × 各自的多个 Capability
```

`Origin` 的 frontend/platform/app/tenant/kind/chat/thread/actor、目标 node/provider/capability、授权工作区和逻辑 session 分别建模。一个入口可以调用多个节点，一个节点可以承载多个提供者，一个提供者可注册多个版本化能力；节点本身也可在执行过程中调用其他节点。入口不固定绑定某个 Harness。

| 模块 | 职责与扩展接口 |
| --- | --- |
| `pkg/protocol` | `hb.v1` 数据契约、稳定引用、能力描述、状态和回执；无平台/Harness SDK 依赖 |
| `pkg/port` | `TaskClient`、`Provider`、`Execution`、`Policy`、`Authenticator`、分拆的 Repository 和 `DeliverySink` |
| `pkg/delivery` | 按 frontend 注册结果接收端，独立投递/确认工作者；失败只重试投递 |
| `pkg/registry` | 提供者实例注册与能力解析、配置工厂注册；重复注册失败，不覆盖原模块 |
| `internal/coordinator` | 来源授权、拥有者校验与本地调用客户端；不执行模型或工具 |
| `internal/storage/sqlstore` | 相同原子领域操作运行于 PostgreSQL 或 SQLite；独立关系表、外键、持久认领与 outbox |
| `internal/node` | 本地唯一 journal、去重、工作区和资源复核、执行与独立控制、事件补传 |
| `internal/transport/httpapi` / `pkg/client` | 前端及父 Agent 的短 HTTP JSON 调用，不等待推理完成 |
| `internal/transport/nodelink` | 节点主动连接 Hub 的 WebSocket；TLS 时为 WSS，认证、心跳、连接代次及自动重连 |
| `internal/transport/direct` | 无 Hub 的本地组合，复用协调、执行、控制及 outbox 契约 |
| `internal/app` / `cmd/hb` | 唯一组合入口，按注册的模式和工厂装配；真实秘密只从私有配置读取 |

核心不得根据 `feishu`、`discord`、`codex`、`dsh` 或 `doubao` 名称分支。新增提供者实现 `port.Provider`，注册工厂与实例即可；新增前端使用 `TaskClient` 并按来源领取/确认结果；新增传输实现同一执行边界；新增存储满足 Repository 事务契约。协议状态迁移、身份角色校验及 cancel 的生命周期处理属于通用规则，不用业务名称代替这些规则。

Provider.Descriptor 在一次节点登记期间保持稳定；新增能力、提供者或输入/输出契约通过明确的注册及能力版本更新，不悄悄更改既有能力的含义。HTTP 和节点帧拒绝未知字段，不兼容线协议变更必须协商新版本。数据库当前为未发布的初始 schema v1，后续发布后结构升级必须新增迁移，不能覆盖既有迁移或静默降级未来版本。

Provider 自行解析和校验其输入；`InputSchema` 描述能力输入，当前框架不包含通用 JSON Schema 验证器。注册只公布真实可用能力，`kind` 只是描述标签，不参与分派。内置 `echo` 提供 `demo.echo.v1` 示例计算；`dsh` 提供 `agent.dsh.turn.v1` 原生文本 Agent。`Invocation.Observe` 在 Execute 期间同步提交原生确认的执行元数据；连续 running 事件更新实际模型而不生成终态或释放认领。

## 调用约定

HTTP 机器可读定义见 [OpenAPI](../api/openapi.json)，Go 类型以 `pkg/protocol` 为准。

| 操作 | 请求与语义 |
| --- | --- |
| `POST /v1/tasks` | 返回 202 和持久任务；只表示已入队，不表示节点或模型已经启动 |
| `GET /v1/tasks/{id}` | 查询执行状态、实际目标及结果；仅允许任务拥有者或受限委派提交者 |
| `POST /v1/tasks/{id}/controls` | 持久保存控制意图，返回控制回执；submitted 不等于执行已经结束 |
| `GET /v1/tasks/{id}/events?after=N` | 按任务事件序号取增量，单页上限 1000；客户端继续传最后序号 |
| `GET /v1/deliveries` | 领取当前 frontend 的未确认结果，包含原来源窗口；不会跨平台改投 |
| `POST /v1/deliveries/{id}/ack` | 前端真实送达后确认；接收端按 Delivery.ID 幂等处理，领取/确认重试不重新执行任务 |
| `GET /v1/nodes/connect` | Hub 模式专有的认证 WebSocket 升级入口；直连模式不挂载 |
| `GET /healthz` | 进程活性和协议版本；不代表模型可用或完整系统就绪 |

每个请求携带 `version: "hb.v1"`、客户端生成且稳定重用的 `request_id`、完整 `origin`、明确 `target`、工作区代号和 JSON `input`。Session 是桥接层的逻辑串行键，不授权绑定任意原生 session；真实适配器必须额外核对原生会话归属和工作区。

幂等命名空间为认证主体 + 完整来源作用域 + request_id。同一键、相同请求返回原任务；同一键修改目标、输入或约束返回 409，不能冒充下一轮。网络重试必须保持原键。Task ID、attempt ID、control ID、节点 incarnation 和连接 epoch 各有独立意义，不能互换。

Bearer 凭据映射固定 frontend 或 node 身份，调用方不能通过请求体声明身份。内置 ACL 精确匹配主体、完整来源、目标、工作区及 session；无匹配即拒绝。前端适配器属于可信身份边界，必须先验证真实平台用户、窗口和控制权限，再使用服务凭据调用本 API；服务凭据不能分发给聊天用户。跨入口共享会话须在各来源明确配置对应 session 授权。

子任务必须由父任务指定的执行节点提交，携带 `parent`、原来源作用域，并命中该节点的委派授权；拥有者沿用父任务。框架限制委派深度为 4，并拒绝会等待祖先独占资源或耗尽祖先持有预算的调用。没有自动父子取消级联或共享原生会话，调用者须显式控制对应任务。

## 节点协议与恢复

WebSocket 首帧 `hello` 包含 version、节点 ID、journal incarnation、并发槽、提供者/能力、工作区代号与规范资源 ID；不包含真实工作区路径或模型凭据。Hub 返回 `welcome` 和新 epoch，旧连接的更新被拒绝。

| 方向 | 帧类型 | 关键载荷 |
| --- | --- | --- |
| 节点 → Hub | `hello` | `node` |
| Hub → 节点 | `welcome` | `node`, `epoch` |
| Hub → 节点 | `assignment` | `task`, `epoch` |
| Hub → 节点 | `control` | `task`, `control`, `epoch` |
| 节点 → Hub | `event` / `control_ack` | `event` / `control`, `epoch` |
| Hub → 节点 | `event_stored` / `control_stored` | 已持久保存的对应载荷 |
| 节点 → Hub | `heartbeat` | `epoch` |
| Hub → 节点 | `heartbeat_stored` | `epoch` |

所有帧都携带 `version` 和 `type`。JSON 消息/结果限制为 256 KiB，节点帧读取上限 512 KiB；当前无日志流、大文件或产物传输。控制先于待派发任务处理，读取循环不等待 Provider.Execute；不能把大产物加入此控制通道。

节点先持久接受收据，再持久记录 running，然后调用提供者。事件在 Hub 明确确认持久保存后才从补传集合移除；重连重发已有事件和回执，重复 assignment 不再次调用 Execute。控制也先保存去重记录，执行不确定时返回 unknown，不自动重复 steer 等操作。

节点进程重启后，已有 accepted/running 收据转为 unknown；框架不假装已经恢复原生执行。journal 身份丢失时 Hub 将该节点未决执行转为 unknown，保留中心认领。节点每 5 秒心跳，20 秒无中心消息则重连；中心心跳超过 30 秒不接受新认领。失联不等于执行停止，也不释放工程锁。当前尚无人工对账/强制释放 API，需在实现原生 Reconcile 契约后提供受控恢复工具。

Provider.Execute 返回显式 Outcome（state + result）；只有确认真实结束才能返回终态，原生连接故障或无法证明结束时返回 unknown 或 error，框架保留认领。原生完成与投递分别记录。Provider.Control 必须及时确认提交，实际结束由执行事件证明。提供者 error 或 panic 产生 unknown 并保留资源，不能当作无副作用失败重跑。

## 存储与部署模式

`direct` 是默认模式，使用私有目录下的 `control.sqlite`、`node.sqlite`，无需 Hub/PostgreSQL。`hub` 明确要求 PostgreSQL；`node` 使用本地 journal，主动连接指定 Hub。Hub 失败或配置错误不会自动退回 direct。

控制 schema v1 包含 nodes、任务、逻辑会话工作区约束、资源池/认领、事件、控制及 outbox。当前为单 Hub 框架，使用协调行的短事务串行化状态变更，认领有界分页并保持同 session FIFO；没有在事务内调用执行器/外部 API，也没有把长任务表示为长数据库事务。后续可在 Repository 内细化锁和索引，无需改动调用方。

每次任务原子认领节点槽、规范工作副本、可选 session 及显式预算；能力描述可声明必须认领的模型账户/GPU 等资源下限，调用方省略这些资源也不能绕过预留；多个别名指向同一工作副本时共用资源身份。节点再核对本机白名单与 journal 占用。当前工作副本默认独占写保护，不宣称支持未验证的共享只读或容器/OS 强制 CPU 隔离；配置预算不等于实际测量或服务商余额。

同一原生会话/工作副本只能有一个执行管理权威。不能同时用其他状态目录的独立实例和 Hub 绕过此规则；模式切换的排空、人工核对和所有权迁移工具仍未实现。

## 构建与启动

Go 版本使用 `1.26.2`，模块最低 `1.26.0`。依赖由 go.mod/go.sum 固定。

```sh
go mod download
go vet ./...
go test -race ./...
go build -o hb ./cmd/hb
./hb -config /absolute/private/config.json
```

配置示例：[独立直连](../config/go-direct.example.json)、[Hub](../config/go-hub.example.json)、[节点](../config/go-node.example.json)。复制到私有位置，替换示例身份、真实工作区和随机凭据；配置、token/DSN 文件权限必须为 0600，状态目录为 0700。没有环境变量插值，不要把秘密放进命令参数。DSN 示例形态为 `postgresql://...`，只写入私有文件；linux-node 实际连接与凭据位置见 [部署记录](../deploy/postgres/README.md)。

Hub 自动应用框架初始 schema。集成测试使用独立临时 schema，不迁移正式库；启动实际 Hub 前应选定专用数据库/schema。仅一个 Hub 是当前部署约定，没有自动多中心选主或 HA。TLS 通过 certificate/key 配置，节点 URL 使用 HTTPS 后自动选择 WSS；私网测试使用 WS，不能据此标记 Tailscale 或真实外网漫游已验收。

如需运行 PostgreSQL 契约测试，设置 `HB_TEST_POSTGRES_DSN_FILE` 指向 0600 的私有 DSN 文件。测试账户需能创建独立 schema；测试自动清理其 `hb_test_*` schema，不触碰其他应用状态。CI 使用专用临时 PostgreSQL service，不使用真实凭据或发送 CI 聊天通知。

## 验证与未完成边界

2026-11-07 框架初始验证：`go test -race -count=1` 包含真实 PostgreSQL 的 30 项测试/子测试通过，0 跳过、0 失败；`go vet`、本机构建和 `CGO_ENABLED=0 GOOS=linux GOARCH=amd64` 构建通过。原 TypeScript POC 类型检查及 20 项测试通过。后续飞书/DSH 接入回归增至 Go **39 项**（含真实 PostgreSQL，竞态测试，0 跳过/失败）、Node **22 项**，详情见 [专项记录](FEISHU_DSH.md)。Go CI 已加入专用 PostgreSQL service 和相同竞态测试，尚未在远程 CI 运行。

已有本地测试覆盖：两入口 × 两节点 × 两提供者、多能力扩展、双向测试 Agent 委派、请求/事件去重冲突、结果来源隔离、并行任务、控制越权及及时性、重连不重跑、取消先于派发、节点重启 unknown、资源别名/账户预算/同会话 FIFO、journal 身份丢失和旧 epoch、panic 保护、本地存储重启，以及繁忙队列不饿死其他工作副本。PostgreSQL 使用 linux-node 的独立临时 schema 验证相同存储契约和完整节点链路。

进程级验证已跑通：默认 direct 不配置 Hub/数据库即可执行；独立 Hub + 两个独立节点进程，通过 linux-node PostgreSQL 的临时 schema 完成两入口 × 两提供者调用和结果隔离。临时进程、schema 及私有测试文件均已清理；没有创建常驻 Hub 服务。

后续新增 `port.Frontend`（ID/Run）及工厂注册，`frontend` 模式可同时承载多个独立入口。飞书使用通用 HTTP TaskClient 指向 direct 或 Hub，平台代码不进入协调核心。DSH Provider 与飞书入口的专项验证及限制见 [FEISHU_DSH.md](FEISHU_DSH.md)。

尚未完成：飞书真实连接及平台送达验收；Discord/Codex/豆包提供者；原生问答/权限及聊天模型切换；任务取消级联；原生对账与管理员恢复工具；工程/身份/绑定的完整管理 API；遥测、OS 配额和产物通道；Tailscale/外网漫游/生产部署与升级验收。不能将框架测试结果宣传为完整机器人或生产集群已上线。

受授权的全局管理快照使用独立 `ClusterInspector` / `ClusterSnapshotReader` 端口与 `hb.cluster.v1`，在 Hub 中显式配置管理 Origin；详情见 [cluster-v1.md](../api/cluster-v1.md)。节点工具复用 peer 传输并核对活动根任务，不按入口或 provider 名称分支。无 Hub 直连不提供此全局能力。
