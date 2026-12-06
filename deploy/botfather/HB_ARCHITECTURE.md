# HB 架构导航

HB 是 Go 实现的多入口、多节点、多 provider、多 capability 桥接框架。入口与执行节点通过协议和端口组合，Hub 可选。BotFather 是管理入口的角色；飞书机器人创建服务是另一个组件，两者需要明确区分。

## 一条请求经过的组件

1. `internal/frontend/feishu` 接收和授权平台事件，按完整 Origin（入口、平台、应用、租户、聊天类型、聊天、话题、用户）区分上下文。短管理规划器只调用宿主管理接口；需要代码、shell 或工程上下文的管理任务交给绑定目录里的原生 agent。选择目录、历史会话、补充输入和控制有各自持久记录。
2. `pkg/client` / `internal/transport/httpapi` 承载任务、管理和集群状态协议。Hub 的 `internal/coordinator` 校验凭据及精确授权。
3. `internal/storage/sqlstore` 在 PostgreSQL 中记录节点、任务、事件、控制、结果投递及资源声明；短事务保证准入、会话顺序和资源占用。`hb_claims` 才是实际持有的调度资源，任务里的计划 claims 不代表已占用。
4. `internal/transport/nodelink` 使用执行节点主动连接 Hub 的 WSS 链路。心跳、分配、控制、事件和管理查询经这条链路传递。未确认记录在重连后按原身份恢复，不重新执行推理。
5. `internal/node` 维护执行日志、白名单工作区、任务 attempt 和 provider 调用。`internal/provider/codex` 使用原生 app-server，`internal/provider/dsh` 使用锁定 DSH worker/API；两者的认证、会话和额度语义分别保持。
6. `pkg/delivery` 与入口的持久投递日志分别确认执行结束和消息送达。平台投递失败只恢复原结果；不能重跑推理或工具来补消息。

## 协议与扩展位置

- `pkg/protocol`：`hb.v1` 核心任务/节点/资源，以及 agent、机器人、卡片、委派和 `hb.cluster.v1` 管理快照。
- `pkg/port`：provider、agent management、cluster inspector、repository、tool source 等接口。
- `internal/app`、`pkg/registry`：组装模式及 provider/tool factories。新增能力通过接口和注册扩展，不根据机器人或 provider 名称在协调核心堆条件。
- `internal/tool/cluster`：模型的 `hb_cluster` 只读工具。沿现有节点 peer 客户端查询 Hub；Hub 校验管理 Origin、节点和活动根任务的 attempt。委派子任务和新机器人不继承管理权限。
- `internal/botmanager`、`internal/frontend/feishumanager`、`internal/tool/botmanager`：创建/配对状态机、托管入口和模型工具。飞书应用的授权、应用创建、接入和连接是不同状态。
- `internal/conversation`、`internal/tool/conversation`：当前窗口卡片的持久操作与不确定投递核对。
- `internal/delegation`、`internal/tool/delegate`：显式跨节点/能力调用及独立恢复。

## 判断状态时的边界

配置已保存、任务已入队、执行已结束和结果已送达需要各自证据。额度暂停、节点掉线和 unknown 可能仍持有工程锁。全局快照不包含聊天正文、模型结果、原生会话 ID 或凭据，也不证明第三方服务/模型已就绪。前端统计来自任务和投递记录，应用连接状态需结合托管机器人 status/诊断。

直连模式使用本机 SQLite 并直接协调单节点，是无 Hub 的正式路径；没有全局集群能力，也不依赖 PostgreSQL。Hub 模式使用中心 PostgreSQL，执行节点保留各自原生日志，不把一个 provider 的会话或额度套用于另一个 provider。

从 `HB_CONTEXT.md` 查找此部署的实际源码、服务目录和节点，再阅读源项目 `docs/PARITY.md` 判断已验证能力；不要将计划或模拟测试当作真实联调结论。
