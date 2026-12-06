# 飞书机器人创建与接入

后续卡片能力和最新部署见[会话卡片工具](CONVERSATION_CARDS.md)：CLI 只读不限制独立的 botfather 创建工具；授权链接可通过 conversation_card 作为链接按钮展示。原生宿主和工具说明已修正“整个环境只读”的误导，既有会话下一轮更新声明，历史任务不重跑。

首版通过通用 `bot-manager` 工具和 `BotProvisioner` / `ManagedBotConnector` 接口实现，调用约定见 [管理协议](../api/bot-management-v1.md)。飞书适配器依据锁定的官方 CLI `v1.0.99` 注册契约调用 device flow，并按官方 Node SDK `1.76.0` 的 `addons` 契约构造手机确认链接；不开放任意 CLI 写命令，不修改当前应用凭据。参考[官方注册实现](https://github.com/larksuite/cli/blob/v1.0.99/internal/auth/app_registration.go)和[官方 SDK 的增量权限与已有应用更新说明](https://github.com/larksuite/node-sdk/blob/main/README.zh.md#自定义权限事件回调addons与更新已有应用)。

## 使用

在已授权的管理机器人私聊说：**“创建一个新机器人，本地标识 research”**。模型调用 `botfather` 的 `begin`，返回飞书授权链接；用户在飞书页面完成新应用创建、命名和授权。链接仅回到该管理私聊，不能发到其他群或公开日志。`alias` 是本地标识，当前不会通过 API 修改飞书显示名称。

授权后在原私聊说 **“查询 research 的创建状态”**。后台取得新应用凭据并核验机器人启用状态后，结果提供新机器人的私聊链接与 `/pair …` 命令。将该命令发送到**新机器人私聊**，完成当前租户中的单一完整来源绑定；随后在新机器人发送一条普通消息使用原配置的执行能力。配对码有效 24 小时，只能完成一次接入；过期后再次请求同一 alias 的 `begin` 更新配对码，不重新创建应用。

`status` 省略 alias 可列出当前授权来源创建的机器人。新应用使用独立前端凭据、会话及持久状态；工作区和执行目标来自管理员模板，不为模型任意创建主机目录，也不自动赋予新机器人 CLI、MCP 或继续创建机器人的权限。群聊默认关闭；启用 `owners[].project_groups` 后，支持机器人选节点、群选工程目录的[群工程模式](PROJECT_GROUPS.md)，只接入原配对主人创建或加入并登记的群；具备平台权限后不要求 @，其他群成员的消息只作为上下文，不自动获得执行权。

新建链接默认增量申请 `im:message.group_msg`（获取群组中所有消息），保留飞书基础模板，设置 `createOnly=true`，避免误选其他应用。不需要在手机开发者后台搜索、导入此权限，但仍需用户在飞书确认页同意；租户审批要求仍由飞书决定。

已有机器人可说 **“给 research 补全群消息权限”**，调用 `botfather` 的 `authorize`，链接固定到已托管应用的 `clientID`，用户在手机确认权限增量；不会重新建机器人或替换凭据、群绑定、工作区和原生会话。随后查询同一 alias 的状态。权限流程有独立持久操作 ID，重启或换新 Agent 继续原 device code；未知申请不重复发起。取消本地接入不撤销已经批准的权限。

创建授权、凭据保存、来源绑定、消息通道连接和平台权限分别记录。`configured` 表示本地路由与执行授权已保存；`connection=connected` 表示消息通道已连接。`permissions.state=granted` 只在原应用的 tenant scope 实际获批后记录，并带检查时间；确认链接或 poll 成功不冒充权限生效。后台权限检查独立于长连接与配对，失败记录 `check_failed`，已绑定机器人继续运行。以上均不代表模型任务已经执行或结果已经送达。

## 状态与恢复

`creating → awaiting_authorization → authorized → pairing → configured` 为正常路径。后台安全恢复同一 device code 的轮询及已登记的连接；不会在重启、超时或丢失响应后再次发起创建。相同完整来源与 alias 的 begin 幂等；每个来源同时只允许一个未完成接入，另起 alias 不能绕过不确定状态。

`unknown` 或 `expired` 需要先到飞书后台核对已有应用，不能推断创建未发生。`cancel` 只停止本地未完成接入，不删除平台上可能已经创建的应用；已 configured 的机器人不能通过此操作停用。首版没有自动找回未知创建结果、删除应用、运行中机器人停用或权限迁移功能。

用户可随时查询、取消，不必等扫码轮询结束；这些操作是短时工具调用，现有 stop/steer 控制通道独立运行。管理工具绑定完整八字段来源及真实活动父任务/attempt（dispatching、accepted、running），不接受模型提供凭据、URL、身份或路径；被委派的子任务和新机器人不继承管理工具。配对入口只接受新应用、预期租户、用户发送的无话题私聊文本与一次性码；配对消息不进入模型任务。

## 部署

采用[管理配置](../config/go-botfather.example.json)、[工具配置](../config/go-botfather-tool.example.json)与[可选 Compose](../deploy/runtime/compose.botfather.yaml)。在原有 DSH tools 中追加 `bot-manager` 项，原节点顶层增加 `"access_file":"/managed-access/access.json"`。未配置该字段、工具或服务的单节点部署保持原来的静态授权路径，不依赖 Hub/PostgreSQL。

- `config/botfather.json`、`secrets/botfather-token`：私有 0600；后者是独立管理服务凭据，不复用飞书 App Secret 或前端 token。
- `state/botfather/registry.json`：私有注册日志，包含 device code、新应用凭据和配对状态；目录 0700、文件 0600，不导出给模型或节点。
- `state/botfather/<id>/`：各机器人独立的私有应用密钥、前端 token、飞书持久收发状态和连接状态。
- `state/bot-access/access.json`：仅包含动态前端凭据与完整精确授权，由管理服务原子更新；节点挂载目录只读，每次认证/授权读取，不需要重启节点。

管理服务以 UID 1000 运行，没有 Docker socket、root 权限或公开端口。Compose 的 HTTP 只用于受信任容器网络，并要求显式允许；跨主机部署应保护管理链路和凭据。动态授权文件是可选本机投影，Hub 模式需将同一受保护投影提供给实际协调端；不能将它描述为已经完成跨主机中心注册数据库。

首版只支持飞书；Lark 品牌响应会停止，不自动切换域名。创建界面可能需要企业管理员允许和相应应用权限；收到授权链接不代表已经创建或开通消息事件，失败时应检查飞书页面与后台配置，不能自动扩大权限。

## 验证范围

隔离测试覆盖锁定原生注册参数及响应、幂等创建、恢复同一轮询、未知结果不重建、跨 alias 并发限制、管理来源和 attempt 隔离、配对来源及一次性码、取消与晚到配对隔离、独立动态凭据和精确授权、文件更新撤销、HTTP 认证及重定向拒绝。测试使用合成身份、临时状态和模拟飞书传输。

真实创建需要用户在飞书页面授权；在完成一次实际创建、配对和新机器人收发前，不能把模拟验证或服务健康视为真实全流程验收。

## 集群管理工作区

管理入口可以使用普通的显式目录绑定：在目标节点白名单中增加专用 `botfather` 工作区，在路由的执行目标配置 `binding`，并通过 `default_target` 选择默认目标。用户后续显式选择仍优先于配置默认值。入口和执行节点通过既有多对多接口工作，代码不根据 BotFather 名称分支。

管理目录模板见 [AGENTS.md](../deploy/botfather/AGENTS.md) 和 [架构导航](../deploy/botfather/HB_ARCHITECTURE.md)。部署时补入私有 `HB_CONTEXT.md` 指向真实 HB 源码、服务和诊断入口。管理 agent 从专用目录执行任务、读取 HB 项目指令和源码，沿普通用户的服务路径维护部署。独立目录的原生会话与其他业务工程隔离。

管理员入口启用 `cluster_status` 后，以 `/` 开头的自然语言查询全局状态可调用宿主 `cluster`，也可直接 `/cluster`。执行 provider 配置 `cluster` tool factory 并限定 origins 后，根管理 agent 可使用 `hb_cluster`；权限由 Hub 的 `cluster_read_origins` 再次核验，普通机器人及委派子任务不继承。接口、状态口径及独立恢复见 [cluster-v1.md](../api/cluster-v1.md)。集群只读查询独立于工程执行队列；需要代码、shell、诊断和变更的请求交给绑定目录里的原生 agent。
