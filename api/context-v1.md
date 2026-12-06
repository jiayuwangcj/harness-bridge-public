# hb.context.v1 — 跨 Harness 可观察历史原文

本协议复用经过 TLS/Bearer 认证的 `POST /v1/agent` 及 `hb.agent.v1` 的
`AgentOperation` / `AgentResponse`。所有操作核对完整 Origin、target、workspace、session；
节点再解析自身白名单实际路径。档案 ID、原生 session ID 以及历史路径本身均不授予权限。
Hub 可选。没有原生 session ID 跨平台导入，没有旧模型或管理模型总结调用。

核心接口为 `port.ContextExporter`、`port.ContextReceiver` 和 `port.AgentTaskPager`；
新提供者通过接口注册，不在交接协调器按 Harness 名称分支。新增提供者必须证明导出过程
不创建/恢复推理、不执行历史工具、不修改原生日志，且接收时将宿主原文/只读工具传入模型循环。

## 管理操作

| action | arguments | response.data | 语义 |
| --- | --- | --- | --- |
| `context_info` | `{}` | `{version,receive,export}` | 声明原文导出/接收能力；version 为 `hb.context.v1` |
| `tasks_page` | `{after:0,until:0}` | `TaskPage` | 初次冻结任务 ordinal 上界；后续保留 until、以 next 为 after，直到 complete |
| `context` | `{offset:0}` | `ContextPage` | 以 op.id 生成/复用不可变来源快照；后续使用同一 op.id 和字节偏移读页 |
| `context_import` | 完整 `ContextPage` | `ContextPage` | 按目标作用域保存页并确认已接收的累计字节偏移；只能将完整、校验通过的档案交给任务 |

`tasks_page` 返回同一完整 Origin、目标、工作区和逻辑会话的原始任务收据；
顺序递增，不是 `/ps` 的最近 200 项视图。其他来源记录可使空页仍推进 next，调用方必须
持续翻页，不用数组非空判断结束。任务输入和真实执行状态分别保留，取消不等于业务完成。

`ContextPage` 机器定义见 [OpenAPI](openapi.json) 的 ContextPage/ContextRef/TaskPage。
字段包括 version、id、digest、format、workspace、path、offset、total、data、complete。
`data` 为 JSON base64，最多 32 KiB 原始字节；SHA-256 对完整 UTF-8 JSONL 计算，包含换行。
源页的 `complete` 表示不可变档案完整，**不是末页标志**；应累计解码后的字节到 total。
接收确认的 offset 为累计接收位置，complete 仅在总长度和摘要一致后为 true。

导入时保留来源 workspace/path 作为历史元数据，同时使用接收操作的目标作用域授权。
来源和目标目录可以不同；不会授予旧路径权限或复制工程文件。单档案上限 32 MiB，
超限、损坏、缺页或不支持均失败并保留旧目标，不静默截断。

## 幂等与新调用方恢复

op.id 必须稳定；上下文档案 ID 为 1–128 个字母、数字、下划线或短横线且首位为字母/数字。
同 ID 的来源快照一旦生成不能被后续变化覆盖。Claude/DSH 的只读 worker 持久保存导出证明，
新调用方优先复用经校验的证明，不因丢响应重新捕获变化后的历史。

导入同一页重复确认时核对偏移、元数据及原字节；乱序、修改页或跨作用域拒绝。
档案在前端与执行节点的私有 SQLite 中持久化；节点不可达时保持原阶段，不能把连接失败
当作原任务已结束，也不能重放原模型/工具来恢复投递。

前端状态机为 prepare → tasks → quiesce → export → assemble → import → commit。
运行中和 unknown 任务保留保护。失败保存阶段与偏移，`/handoff recover` 继续原操作，
`/handoff cancel` 保持原目标。新工程输入可先保存；已提交且状态未知的调整不能重新入队。

## 任务接收

任务可选 `context:{id,digest}`，必须在首次受理之前持久冻结，随后同 ID 重试保持请求指纹。
Hub 和目标执行节点均须升级后才能发送该字段；旧严格解码端点不支持该扩展。
节点按完整目标作用域核对档案长度、完整性和摘要，再构造 `Invocation.Context/Tools`。

短档案（最多 48 KiB）直接附上引用原文；长档案通过绑定该 invocation 的只读工具
`hb_context_read({offset:0})` 返回 `{offset,next,total,digest,text,read_only:true}`，每次最多
8192 字节且不切断 UTF-8 字符。调用方按 next 读取到 total，不可将“复制完成”描述成
“模型已读完”。工具不接受任意路径、其他档案 ID 或来源参数。

原文明确标记为历史观察；旧工具调用不构成重放授权，未完成工作保持未完成。
连续切换会冻结前次已导入档案的引用，并校验来源/摘要后按原字节继续传递，不依赖
中间模型已阅读档案或生成任何原生日志。显式解除档案后不重新引入，档案链总大小仍受
32 MiB 限制。较新的本会话消息和执行证据优先于冻结档案。后续轮次保持档案引用可用；显式重置、
切换目录或选择其他原生会话解除自动引用，原档案保留供核对。
