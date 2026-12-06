# 可选 MCP 工具适配器

2026-11-07：Go 适配器使用官方 `github.com/modelcontextprotocol/go-sdk v1.8.0`，通过现有 `ToolSource/Tool` 与 DSH 原生工具通道集成。MCP 与 CLI 可以同时注册，同一节点可以接入多个 MCP 服务；直连模式不需要 Hub、PostgreSQL 或额外的 MCP 聚合服务。

## 飞书服务与认证边界

首先区分应用访问令牌、用户访问令牌和个人 MCP 服务链接，不能以同一个“授权文件”概念处理：

| 接入身份/方式 | 凭据生命周期 | 当前桥接状态 |
| --- | --- | --- |
| 应用身份 `tenant_access_token` | 服务端用 App ID/Secret 获取，按响应有效期缓存并在到期前重新获取；最长 2 小时，无需人工定时复制 | 飞书消息通道与 bot 身份 CLI 已由官方 SDK/CLI 处理应用令牌；通用 MCP 适配器尚未接入动态令牌提供器 |
| 用户身份 `user_access_token` | 需要用户授权；持续使用还需要按所用授权流程管理刷新凭据与重新授权 | 桥接尚未实现用户 OAuth 登录与自动刷新；已有 CLI 用户模式只接受外部提供的用户令牌 |
| 个人远程 MCP 服务链接 | 遵循该 MCP 产品自身的链接有效期及重新授权规则 | 可选静态连接配置，不作为应用身份 MCP 的默认接入方式 |

应用令牌生命周期见[自建应用获取 tenant_access_token](https://open.feishu.cn/document/uAjLw4CM/ukTMukTMukTM/authentication-management/access-token/tenant_access_token)。长期运行的应用接入应复用服务端受限保存的应用凭据，由认证组件获取令牌，不能要求管理员把两小时令牌反复填入连接 JSON。App Secret 当前部署在 linux-node 的 `~/service/harness-bridge/app/secrets/feishu-app-secret`，不是 MCP 连接文件。

[官方 OpenAPI MCP](https://open.feishu.cn/document/mcp_open_tools/mcp-overview) 支持应用与用户两种访问凭证，配置应用信息后可自动获取应用令牌。这与下面的个人远程文档 MCP 不是同一接入流程；其工具命名和权限也不同，接入时必须重新核对真实目录及精确名单。官方产品支持自动认证，不代表本桥接已经完成相应服务的部署或认证集成。

用户提供的[飞书工具列表](https://open.feishu.cn/document/mcp_open_tools/supported-tools)目前包括用户搜索/信息、文档搜索/读取/创建/更新/列举、文件读取及评论工具。实际目录与参数以授权服务的 `tools/list` 为准，本地不伪造 schema。

[官方个人 MCP 说明](https://open.feishu.cn/document/mcp_open_tools/end-user-call-remote-mcp-server)已提示：个人 MCP Token 托管链路将逐步下线，推荐使用 CLI；新建服务链接有效期为 7 天。MCP 作为可选能力与已有 CLI 并存。不要把服务链接有效期、上游用户 token 刷新或桥接自身 OAuth 当成同一件事。

MCP 服务 URL 可能本身就是个人凭据。现有机器人 App ID/Secret **不是** 用户 MCP 授权。本适配器不将机器人凭据换成另一身份，不运行隐式 OAuth、不读取其他工程的配置，也不把连接 URL/headers 暴露给模型、命令行或公开日志。身份字段是管理员核对的归属声明，不代表桥接已向飞书验证该 URL 的真实用户；创建服务时必须确认授权用户正确。

## 模块与工具约定

工厂 `mcp` 注册在应用组合根；协调器、调度器和 DSH 不判断飞书名称。`ToolSource.Bind` 按完整 frontend/platform/app/tenant/kind/chat/thread/actor 匹配授权，只做本地绑定，不把网络发现放在控制通道之前。

每个 MCP 配置使用独立 `id`，例如 `feishu`，向模型提供两个工具：

- `mcp_feishu_tools`：读取真实工具目录及 input schema，只返回 `read_tools` 中的工具。支持 `{"cursor":"…"}` 继续服务端分页。
- `mcp_feishu_call`：接收 `{"name":"fetch-doc","arguments":{…}}`，工具名必须匹配本地精确名单；模型不能选择服务器 URL、headers、身份或授权来源。

模型先读取目录，再按真实参数 schema 调用。每次工具操作新建 MCP 会话，避免不同用户、聊天或服务共享认证会话；首次请求执行 initialize/initialized。支持 Streamable HTTP 的 JSON 和 SSE 响应，不启用旧独立 SSE 传输、stdio、服务器主动 sampling、文件系统 roots、elicitation 或后台工具变更推送。发送协商版本为 `2025-06-18`；SDK 保留协议协商能力，禁用自动 multi-round-trip 与流重连，并在传输层限制每次宿主调用只能发送一次 `tools/call`。

远端目录新增工具不会自动获得权限；`readOnlyHint` 只是上游提示，不能扩大本地权限。`read_tools` 是管理员确认的读取工具精确名单，不支持通配符；不要将写工具加入该列表。首版没有写操作审批/持久副作用对账，`create-doc`、`update-doc`、`add-comments` 等不在示例名单中。

`isError=true` 保留为 `ok=false`；HTTP、协议及连接错误返回脱敏失败，不根据错误重放调用。调用超时默认 30 秒，最多 120 秒，单次 HTTP 请求最多 10 秒，响应/模型结果限制为 256 KiB。禁止自动跟随重定向。取消会中止本地请求，并对确已发起的调用尝试发送原 request ID 的 MCP 取消通知和关闭会话；清理请求有独立短超时。远端是否真正停止仍取决于服务端实现，不能据此推断远端副作用已撤销。

当前只处理文本与 structuredContent；图片/文件等其他 content 类型明确标为 unsupported，不假装已经下载或发到飞书。因此示例没有开放 `fetch-file`。远端审批、用户输入及 OAuth 工作流保持未实现。

## 配置与启用

将 [工具配置](../config/go-mcp-tool.example.json) 放入 DSH provider options 的 `tools` 数组，可与 `feishu-cli` 项并存。`id` 应唯一，多个服务/用户可各自配置完整来源与私有连接文件；同一来源需要多个服务时配置不同的 `id`。

连接文件格式见 [示例](../config/mcp-connection.example.json)。URL 和可选 headers 直接来自你实际获授权的远程服务；不猜测历史接口或自动生成凭据。`identity` 可为 `user` 或 `service`，两者都要求 tenant 与来源一致；用户身份还要求 actor 一致。HTTPS 是默认要求；只有管理员为受信任的内网服务明确配置 `allow_insecure_http: true` 才允许 HTTP。

静态 MCP 连接配置在 linux-node 的建议路径为 `~/service/harness-bridge/app/config/feishu-mcp-connection.json`，文件 0600、属主 UID/GID 1000，以便容器读取。它不是应用令牌的人工更新文件，也不能单靠此配置获得自动换取或刷新令牌的能力。请不要把 URL 发到聊天或提交 Git。归属 tenant/actor 从已经确认的私有 route 复制，不能使用示例标识。

若使用个人飞书 MCP：

1. 打开[飞书 MCP 配置平台](https://open.feishu.cn/page/mcp)，核对用户身份，按需选择工具并完成授权。
2. 将实际服务 URL 写入上述私有文件，填入真实归属 tenant/actor；如服务配置要求 headers，一并保存。链接过期后由用户重新授权、更新私有文件。
3. 在私有节点配置加入 MCP 工具项，匹配现有精确来源。将 [可选 Compose override](../deploy/runtime/compose.mcp.yaml) 复制到私有部署目录，用 `docker compose -f compose.yaml -f compose.mcp.yaml …` 启动。默认 Compose 不挂载或要求该文件，因此未启用 MCP 的部署不受影响。
4. 先验证 MCP 连接和真实目录，再在授权私聊请求“搜索我可访问的文档”或“读取这篇文档并总结”。权限不足、服务过期与真实结果分别处理，不能通过重跑模型恢复投递。

**飞书生产 MCP 尚未启用/验收**；接口实现与模拟协议测试不替代真实授权验证。linux-node 已安装适配器，当前配置仍只启用 CLI。2026-11-07 按用户要求删除部署目录中未启用的静态连接 JSON、连接模板、待启用节点配置及对应 Compose override；删除前已确认运行配置与容器没有引用这些文件，应用凭据保留。应用身份接入应使用应用凭据自动认证的服务方案，相关集成仍待实现，不能用手填短期 token 代替。上述个人远程 MCP 配置步骤仅供明确选择该方式时参考。

旧 DSH 会话工具声明迁移及真实合成探针见 [扩展说明](FEISHU_EXTENSIONS.md#旧会话新增工具与授权变更)。已失败真实消息保留失败状态，不自动重跑，后续新消息使用修复逻辑。

## 验证

独立临时状态与官方 SDK 测试服务器覆盖 JSON/SSE 发现、精确名单（包括误导性的 readOnlyHint）、结构化/错误/不支持内容、全部来源字段隔离、凭据撤销、取消、重定向拒绝、响应遗失不重放、SDK 重提交防护、凭据脱敏与大小上限。测试不连接飞书生产数据，不发送真实消息或读写真实文档。

本次验证结果：Go 55 项测试/子测试通过（含真实 linux-node PostgreSQL 的独立临时 schema，`-race -count=1`），0 测试跳过/失败；Node 27/27 通过（含旧会话工具声明迁移回归）。`go vet`、TypeScript 检查和 Linux amd64 构建通过。MCP 本身使用官方 SDK 的独立模拟服务验证，不是飞书生产联调证据。
