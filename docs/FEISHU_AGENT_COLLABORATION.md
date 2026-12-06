# 飞书群内 Agent 协作方案

状态：2026-11-07 已实现 Go 首版受控委派、持久收据、工具与飞书适配器，独立模拟验证通过；尚未完成真实群聊/豆包联调。线上功能默认关闭，未变更应用权限或群聊授权。

## 官方依据与适用边界

[Bot @Bot / Agent @Agent 官方指南](https://open.feishu.cn/document/mcp_open_tools/integrating-agents-with-feishu/agent-at-agent-for-complex-tasks)明确支持群内机器人通过 @ 交接任务。应用需要 `im:message.group_at_msg.include_bot:readonly`；指南另列出 `application:bot.basic_info:read`。机器人须在目标群内并配置职责。权限与发布状态需要分别核对。

[消息接收事件](https://open.feishu.cn/document/server-docs/im-v1/message/events/receive)区分 `sender_type=user|bot`，接收机器人 @ 与接收全部群消息是不同权限。本方案选择明确 @ 触发，不以申请全部群消息权限代替任务关联。

协作指南要求使用富文本 mention。实现按[发送内容结构](https://open.feishu.cn/document/server-docs/im-v1/message-content-description/create_json)构造 `post` 中的 `at` 节点，由已配置的目标身份生成；普通显示名和模型输出的 `@某某` 不构成已送达的交接。教程里的 action/text 是示意，不能直接充当 OpenAPI 请求体；消息格式须用锁定 SDK 的契约测试确认。

据上述机制，可以设计“用户 @HB → HB 委派给已授权的群内 Agent → 对方 @HB 返回结果 → HB 汇总”的流程。豆包工作是否允许被此应用触发、是否按约定回传，以及具体租户/套餐限制，均须用真实应用验证。文档不能证明已取得豆包模型 API、账户额度共享或双向调用能力。

## 与已有框架的关系

| 调用路径 | 职责与状态 |
| --- | --- |
| HB 节点间任务协议 | 选择节点/Provider，管理执行、资源、控制和收据；真实 DSH/Codex 双向委派仍待完成 |
| 飞书 Bot @Bot | 外部 Agent 的群内任务交接；首版适配器与模拟验证完成，真实对端待验收 |
| 飞书远程 MCP | 使用已授权工具读取文档等业务资源；适配器已实现，生产授权待完成 |

设计上两种 Agent 交接共用平台无关的委派语义，通过端口和注册适配；不在协调核心按“飞书/豆包/Codex”增加分支。群内协作可在 direct 模式使用，不要求 Hub、中心 PostgreSQL 或先启用远程文档 MCP。群消息不提供节点资源锁、原生会话控制或跨机文件访问，这些仍由执行框架负责。

## 必要约定与首版边界

- 主体：保留完整 Origin，在独立版本 `hb.delegate.v1` 中以 Subject 显式区分 user/bot 与身份命名空间；原任务协议的用户 Origin 不接收机器人回复。最初请求人、直接发送者和委派对象分别记录；机器人回复不能冒充用户或继承用户令牌、工作区权限和控制权。不能从转述文本猜测最初授权人。
- 目标：管理员将逻辑 Agent 名绑定到具体租户、应用视角下的机器人 ID、群/话题和允许任务。模型仅选择已授权逻辑目标，由适配器生成 mention；不允许模型选择任意群或身份。
- 交接：持久化委派 ID、父任务、来源话题、目标、发送消息 ID、截止时间和结果关联。平台确认发送、外部 Agent 接收、外部执行完成、最终投递分别记录；发送成功只证明平台受理。
- 回传：只将正确来源、目标和话题下，与待处理委派明确关联的消息作为候选结果。第三方未回传关联号时，需要验证可用的回复链或明确的一次性交接规则；不将群内任意消息作为结果，不声称仅靠提示词完成可靠关联。
- 循环与恢复：首版固定一跳，不向已委派的子任务提供外部委派工具，不接收机器人发起的新任务。每个父任务 attempt 默认最多 4 次委派（可配置 1–20），同一对端的不同别名不能绕过不确定活动限制，同一回复消息最多消费一次。超时/断线为未知状态，先核对发送与回传收据，不重新调用模型或另发一项可能重复的任务。
- 控制：用户停止/纠偏走独立控制通道。外部机器人取消与 steer 单独声明能力；对方未确认时只停止本地等待或记录取消请求，不声称外部推理已停止。迟到结果不重新激活已取消任务。
- 工具：新增受限的委派工具与适配器，不直接开放现有只读 CLI 的通用消息写入。发布到群中的内容须经过该群的可见性授权，不能自动带出私聊历史或宿主路径。

角色与流程可由提示词、Memory 或 skill 配置；身份校验、授权、持久收据、去重、任务关联与循环预算需要宿主实现，不能只依赖模型遵守提示词。

## 当前缺口与验收顺序

Go Normalize 和原 TypeScript POC 继续拒绝 bot 作为用户任务发送者；Go Accept 在显式启用协作模块时，另走已有委派的回传处理，不提交新推理或控制。CLI 保持只读。已新增通用 `delegate` 工厂与独立 Bearer 认证网关，不需要把 CLI 的通用消息写权限开放给模型。线上仍只有原精确私聊来源，未启用协作模块。

1. 已用锁定 Go SDK、官方 Channel RawClient 与独立 HTTP 模拟服务验证 bot 事件、post/at、话题及稳定 UUID。实现与状态约定见 [协议](../api/delegation-v1.md)。
2. 已用独立临时状态及模拟传输覆盖：陌生机器人、主体冲突、伪造结果、跨话题回传、重复事件、互相 @ 循环、超时/取消/迟到结果、投递故障不重跑。
3. 用户确认专用测试群及对端后配置精确来源与目标，先验收一个请求和一次回传，再测试多角色接力。记录豆包等对端的实际触发/回传/控制能力，未验收前保持功能关闭。

## 配置与手动联调

- 前端完整示例：[go-feishu-collaboration.example.json](../config/go-feishu-collaboration.example.json)。协作 peer 的每条 Origin 必须对应前端 routes，首版只允许显式配置的群话题（group + 非空 thread），不从私聊向群自动外发。身份 namespace 为 `p.Key(platform, app)`，即紧凑 JSON 字符串数组 `["feishu", app_id]` 的 SHA-256 小写十六进制值；不能沿用示例应用的 namespace。
- 节点工具项：[go-delegate-tool.example.json](../config/go-delegate-tool.example.json)，追加到 DSH provider 的 `tools`，保留 CLI/MCP 既有项。节点工具 grant、前端 peer 和真实父任务必须匹配同一完整 Origin；`research` 等是管理员配置的逻辑别名。
- 为网关单独生成随机凭据，保存为 `secrets/agent-delegation-token`，0600、UID/GID 1000；不能复用飞书 App Secret、模型 Key 或已有 frontend→node Token。使用 [Compose override](../deploy/runtime/compose.collaboration.yaml) 分别只读挂载给 node/frontend。示例明确允许 Compose 私网 HTTP，未发布主机端口；跨信任网络使用 HTTPS，前端支持私有 `tls_cert_file`/`tls_key_file`。
- `collaboration` 缺省时不创建网关或委派 worker；未配置节点工具时不向模型提供委派能力。默认 Compose 不依赖新 token 文件。已有 standalone/direct 部署保持可用，无需 Hub/PG。

真实联调顺序：在开发者后台申请并发布本文列出的 include_bot 与机器人信息权限，确认应用已有发送消息权限；建立本工程专用群，将本机器人和待测对端加入，确定真实群/话题及对端身份；只为确认的人和来源配置 route/grant。对端需能在相同话题 @HB，并在最终回复中保留 `[hb-result:<id>]`。配置就绪后，用户可请求“让 research 调研……并汇总回复”。模型通过 `delegate_peers_targets` 发现目标，再调用 `delegate_peers_call`。这条真实发送链路尚未执行。

回传文本及文本型 post 可用；图片/文件等资源明确 unsupported。富文本发送内容序列化后限制在 28 KiB 内。对端不遵守回传约定、未触发或超时，记录不确定，不猜测它已执行或重新派单。首版没有外部机器人主动请求 HB、任意多角色自动接力或远端 cancel/steer；角色提示词/skill 不能替代这些宿主约定。动态创建新机器人由独立的可选 [BotFather 管理工具](BOTFATHER.md) 负责，不通过机器人回传消息触发创建。

本轮 Go 77 项测试/子测试通过，含真实 linux-node PostgreSQL 的独立临时 schema，`-race -count=1`，0 测试失败/跳过；`go vet` 通过。没有调用真实群聊、豆包或付费模型。锁定 SDK 的令牌错误重试与响应遗失也由传输门控测试确认不会再次派发同一请求。
