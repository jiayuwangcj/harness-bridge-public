# 新 agent 接手故障调用

恢复是独立管理能力，不依赖原工程 agent 的上下文，不占用工程执行槽。
飞书普通恢复流程优先提供操作按钮；命令保留兼容与调试用途。按钮可直接交给宿主
控制器，不依赖管理模型额度，作用域与投递恢复约定见[飞书控制交互](FEISHU_CONTROLS.md)。
每条以 `/` 开头的自然语言管理消息启动独立规划；`recover` 工具和 `/recover` 快捷入口
使用相同宿主实现。各飞书实例分别保存管理和投递记录，Hub 与直连模式
共用 `AgentManager`、`Reconciler` 和节点执行日志。

可以说：“/ 核对原任务的真实结果，然后新建 agent，不重跑旧任务。”模型先查
实际任务，再调用恢复工具。模型服务本身不可用时，仍可使用快捷入口：

| 入口 | 行为 |
| --- | --- |
| `/recover` | 查询本来源的任务、待投递回复和历史未确认管理调用 |
| `/recover reconcile 任务ID` | 核对原生结束证据，持久记录已证明的结果 |
| `/recover delivery 任务ID` | 只重投原结果，保留投递 ID、内容和逐段 UUID，再确认队列 |
| `/recover receipts` | 检查本窗口旧回复及额度暂停/恢复通知的投递，不重复管理推理或工具 |
| `/recover new` | 确认空闲后更换原生 agent 映射，保留目录与历史 |

新建 agent 不会重跑失败任务。核对成功只表示节点已记录；Hub 接收事件、资源
释放与平台投递分别确认。管理响应丢失可再次核对同一任务，终态不产生重复
结束事件。恢复回复独立投递，不被更早已过期的管理回复挡住。

Claude Code 已超长的旧会话可用 `/compact` 或管理工具 `compact` 提交独立压缩任务，
沿用原生会话与完整原文，压缩本身限制摘要输出以留出窗口空间。与原工程任务分别
查询和核对：压缩成功不将旧失败任务改为完成，也不会自动重跑其命令。
未知压缩调用用原维护任务 `/recover reconcile 任务ID` 读结束证据，不能再提交一次
压缩来“恢复”。没有原会话、不支持或尚有未知活动时不静默新建会话。见[压缩约定](SESSION_COMPACTION.md)。

## 调用约定

`hb.agent.v1` 增加节点管理 action `reconcile`，参数 `{"task":"原任务ID"}`。
检查完整 Origin、目标、工作区和逻辑会话；任务 ID 本身不授予权限。
节点调用可选 `port.Reconciler`，不按 provider 名称分支。

`Reconcile(ctx, Invocation)` 只读原生证据，禁止调用 Execute、提交输入、继续
推理或重复工具。只有已证明的 succeeded/failed/cancelled 和合法结果可写入
终态。正在执行、缺失记录、断连、超时、不支持、无效返回、panic 或落盘失败
均保留保护。节点持久事件证明尚未派发时，也能记录 `native_not_dispatched`；
不能用 provider 返回的错误码冒充这一证据。未结束任务的执行意图事件必须保留。

Codex 在创建线程/导入历史前保存 preparing 收据，在 turn/start 前保存 submitting 意图；新 agent 可证明准备阶段未提交用户输入，并允许新建会话，未知历史注入不重复。已提交的调用通过原 task/attempt/request 收据读取原线程的 turn。DSH 使用独立只读
worker：不传密钥、模型、输入和工具，不安装远端模型适配器，不 create/resume/run。
DSH 映射、调用收据和操作去重另行持久保存，状态目录有单进程锁。执行日志使用独立的 64 MiB 读取上限，凭据仍限制为 1 MiB；超过日志上限会明确失败，不截断或清空记录。
恢复不修改原生历史。升级前缺少 DSH 收据的未知调用不能据此自动解锁。

Codex 工具刷新与显式历史继承共用 32 MiB 原文上限，长记录以私有文件引用传递，
避免切回已有 Agent 时被旧 2 MiB 限制挡住或一次性注入旧历史挤满上下文。文件在创建
新线程前持久保存并校验；文件保存失败、损坏或未知导入不重复提交工程输入。重启后
使用原 task/attempt 核对，旧失败任务保持失败，下一条新输入可继续保留原历史。

## 失败边界与测试

| 边界 | 新 agent 的接手方式 | 测试位置 |
| --- | --- | --- |
| 模型目录、设置及选择卡片失败 | 用新管理调用读 models/model/status；首次解析冻结完整选择及原操作 ID，设置丢响应只核对当前值，投递重用冻结卡片/UUID；目录变化不将旧完整 ID 解释为另一模型；不重跑工程任务 | modelcatalog、provider codex/claudecode model_selection、frontend/feishu models 测试 |
| 群接入、群名/公告写入及工程状态卡失败 | 同群幂等注册修复授权投影；`/group status/recover` 读回未知写入，不重放；未知首次状态卡经同群、同机器人消息核验后用 `/group panel 消息ID` 恢复关联 | botmanager conversations、feishu project_groups/groups/group_transport；见 [群工程模式](PROJECT_GROUPS.md) |
| DeepSeek 余额查询失败/丢响应 | `/usage` 或新管理 agent 的 `usage` 在同一授权执行实例重新发起只读 GET，无工程推理或副作用；未读到余额不冒充零；结果投递恢复沿用冻结快照 | balance、provider/dsh、provider/claudecode、frontend/feishu balance 测试 |
| 管理模型或工具中断 | 新消息独立规划，先查实际配置/状态；旧 planning/applying 不重放 | frontend/feishu dialogue、agent_recovery |
| 节点/Hub 断连、响应丢失 | 原事件流重连，核对旧任务，禁止再次 Execute | integration recovery、framework |
| 原生推理、进程退出 | 按原收据找结束证据；未结束保持 unknown | provider/codex、provider/dsh recovery |
| 日志写入失败、重启 | 再次核对并提交终态；失败提交不能报告成功 | integration recovery_faults |
| 结果发送、队列确认失败 | 原结果、UUID 重投或重确认，无模型执行 | frontend/feishu 投递及队列契约 |
| 图片/文件捕获、上传、发送及外链发布失败 | `/artifacts status/recover/link/revoke` 查询原快照及各阶段证据；新 agent 从缓存恢复，已确认附件不重发，过期未知发送保留保护 | artifact、frontend/feishu artifacts、integration artifact；见 [产物说明](ARTIFACTS.md) |
| 卡片发送/更新失败 | 新父任务的 conversation_card status 读取旧 handle，未知写操作不重发 | conversation/service_test.go |
| 创建机器人失败 | 新父任务的 botfather status 查询旧 alias，可取消本地接入 | botmanager/service_test.go |
| 已有机器人补授权失败/丢响应 | 新父任务的 botfather status 查询同一 alias 的 permissions 操作；恢复原 device code，直接读原应用 tenant scope，不替换凭据/会话，不重发未知申请 | botmanager/authorization_test.go、feishumanager permissions/provisioner 测试 |
| 外部 agent 委派 | delegate_<id>_recover 查旧委派 ID，可停止本地等待；绑定新父任务与完整来源 | delegation/service_test.go |
| CLI 凭据/权限失败 | 修复授权文件后新 agent 绑定工具；命令不自动重放 | cmd/hb-lark/main_test.go |
| MCP 连接/权限失败 | 服务/授权恢复后新 agent 建连接，显式重新请求只读调用；未知工具不自动重发 | tool/mcp/mcp_test.go |
| 排队取消/调整、追加丢响应 | 独立管理 agent 查看原文与原任务；显式 append recover 使用原 Control ID，unknown 不自动重发 | frontend/feishu supplements_test.go |

运行中普通消息默认排队，点击调整才向原任务提交方向，交互与 `/append` 恢复约定见 [SUPPLEMENTS.md](PARITY.md)。节点链路在同一可靠连接中每条未确认事件/控制收据只发送一次；重连后才从持久 outbox 重放，避免慢数据库导致重复积压，不重新执行任务。MCP 取消即使先于取消回调调度完成，也会发送原请求 ID 和会话对应的取消通知；重复关闭响应不重复通知或等待已撤销的回调。两者均有定向竞态/断线测试。

自动化覆盖两个节点、两个前端、SQLite/独立 PostgreSQL schema 的 Hub，以及
无 Hub 的两个独立实例。测试仅用模拟标识、临时状态及假密钥。原生 DSH 使用
锁定包和真实 JSONL，仅替换模型传输，并验证恢复前后文件内容相同。

断电、数据库不可用、网络隔离、授权撤销、额度不足或缺少上游结束证据时，新
agent 返回依赖条件，不伪造恢复或强行解锁。上游不提供充分核对能力的未知卡片、
应用创建等写操作仍需人工核对；取消本地等待/接入不等于取消或删除远端操作。
平台 UUID 超过去重时限时也须先核对真实送达。

新增任何可能失败的调用，须定义稳定操作 ID、作用域、执行/配置/送达证据、
丢响应后的查询入口、新 agent 接手方式及未知状态下禁止重复的操作；通过接口
扩展，并增加失败、重启、第二调用方、跨来源拒绝和无重放测试。调用返回错误
不能直接解释为远端什么也没发生。

自然语言输入和回复投递的并发时序、两秒接收反馈、旧规划撤回、控制目标固定及失败队列隔离约定见 [RESPONSIVE_INPUT.md](RESPONSIVE_INPUT.md)。接收提示不依赖原工程会话；回复和确认卡片失败不会阻止新输入，不能通过新输入自动重放未知操作。

跨 Harness 交接使用独立只读 `ContextExporter` 与接收端 `ContextReceiver`，先核验能力与授权路径，
通过 `tasks_page` 固定上界保存任务证据，再以稳定操作 ID、偏移及 SHA-256 传递原文。
Claude/DSH 的新只读 worker 无模型密钥，Codex 直接读授权原生历史；旧模型额度耗尽无需先调用旧 agent。
`/handoff recover` 从原阶段恢复，丢失导出响应复用原证明，丢失导入响应复用相同页；
`/handoff cancel` 恢复未提交的本地排队输入。未知 steer 不重发，运行中或未知任务不强行解锁。
32 MiB 超限、原文损坏或节点离线会暂停切换；原目标和未完成状态保留。详见 [AGENT_HANDOFF.md](AGENT_HANDOFF.md)。

DSH 原生插件使用稳定 dispatch intent、不可变 generation、原子 active 指针及独立无密钥管理 worker。`/plugins status 操作ID`、`/plugins recover 操作ID` 查询原操作；`/plugins disable 包名` 可在插件自身加载失败后保存禁用配置，下轮生效。安装受理不等于安装成功或加载成功，不以再次 npm install 恢复丢响应，见 [DSH_PLUGINS.md](DSH_PLUGINS.md)。

原生 `conversation_group` 与 `/group` 共用持久群操作记录及未知字段保护。新 Agent 用原操作 ID 查询，群元信息仅只读核对；建群已返回 ID 而工程登记失败时只补登记，未知平台建群不能重新创建。Codex 更新工具时保留旧原生线程并传递完整原文；导入中断且持久准备阶段证明尚未提交新输入时，恢复原线程以允许新的用户输入，不重跑失败任务或历史工具，不要求丢失记忆的 reset。详见 [群工具协议](../api/conversation-groups.md)。

群初始化由独立 worker 读取管理员、scope、节点工作区；读失败或绑定事务失败时保留未绑定状态，新进程可从原建群记录恢复工程名称并继续只读核对，无需旧 Agent、不重新建群、不重跑用户任务。初始化中的消息进入 `group_input`，保留接收反馈及撤回能力。自动工程状态卡直接向已授权群发送；首次写入仍先留 intent，SDK 禁止重放，未知状态须查询原卡片证据。

## 工作区元数据更新与旧队列

增加递归工作区等协议字段时，Hub、入口和执行节点须使用兼容版本。进程 active
不代表已连接：发布后检查 Hub 实际心跳，并以原来源查询两种 Agent 的同一路径和
资源身份；不能仅检查 systemd 或容器存活。递归根授权同时落实到入口和 Hub grant。

节点注册时，在同一事务中按当前工作区及账户配置刷新仍为 queued 的资源锁，保留任务
ID、attempt、请求、顺序及会话，不提交新任务。已派发、运行或未知调用不自动改写；
配置改变且存在活动调用时继续拒绝注册。回归覆盖旧队列新增父目录锁、重复注册、
共享锁排他，以及带递归元数据的真实 WebSocket 重连与无推理查询。

2026-11-17 并发规则更新：目录独占锁与物理资源相对路径的重叠检查分别处理，独立
子目录不再共同独占递归根。Hub 调度与节点本地持久接收均保护同目录、父子目录及
unknown 调用；旧 queued 锁在注册时刷新，原请求与 attempt 不变。委派若会等待自身
祖先目录则拒绝入队，避免父任务等待子任务形成死锁。节点 slots 可在无活动调用时
随注册事务调整，共享账户资源池继续执行账户总并发限制；不靠改任务状态扩并发。

旧版本遗留的派发任务若被新节点拒收，先冻结协调和执行两端并备份数据库，再核对
相同节点 journal incarnation、该任务的收据和事件。仅在执行记录能证明尚未接收时，
才可维护原 attempt 的锁记录；必须保存独立操作意图、修改前后证据和原子事务结果，
丢响应后先读取核对。不得据“离线”或“没有最终结果”重置状态、清锁或重跑请求。

积压保护、执行无进展/超时、断流和上下文错误的诊断约定见 [QUEUE_PROTECTION.md](QUEUE_PROTECTION.md)。

## 流式卡片预览

预览与最终结果投递相互独立。`/recover` 提供当前窗口待核对预览的查看/恢复按钮；
新管理 Agent 可通过 `/recover stream 任务ID [resume]` 读取原调用证据，已知幂等调用在
55 分钟内沿用 UUID、序号及冻结正文；未知创建不重建。完整作用域、故障边界和平台契约
见 [入口约定](../internal/frontend/feishu/README.md)。模型/工具任务绝不因卡片恢复重跑。
