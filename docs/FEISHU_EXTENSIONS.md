# 飞书 Channel SDK 与 CLI 扩展

日期：2026-11-07。官方依赖锁定为 Channel SDK `v0.1.0`、Feishu CLI `v1.0.99`、OpenAPI SDK `v3.12.2`。CLI 使用 Go credential/platform 扩展接口，DSH 只通过通用宿主工具协议调用，不在协调器中添加飞书判断。

## Channel 的使用范围

飞书适配器使用独立 [Channel SDK](https://github.com/larksuite/channel-sdk-go/tree/v0.1.0) 的客户端、机器人身份核验及错误分类。身份核验只返回布尔结果；该版本内部身份日志无法通过自定义 logger 关闭，因此在隔离子进程内屏蔽 stdout，不将真实身份写入容器日志。

消息接收保留原始 SDK dispatcher：授权与本地 SQLite 持久化成功后才确认事件。Channel `OnMessage` 在内存队列回调前已确认，不能替代该持久入口，也不能将不同用户/话题的消息合并成一个请求。发送使用 Channel 的公开 `RawClient`，保持原始消息/话题目标和稳定 UUID；不用会更换目标的自动 fallback。这里没有启用 Channel 的流式回复、附件下载或卡片操作回调，不把库已有 API 标为产品已实现。

## 通用工具接口

`port.ToolSource.Bind(Invocation)` 只返回当前可信来源可调用的工具。`Tool.Definition` 是模型可见 schema，`Tool.Call` 接收独立取消上下文；工具工厂在应用组合根注册。DSH 配置 `tools` 可以为空，直连及 Hub 均使用相同接口。后续工具实现新增工厂即可，不需要修改调度器或 DSH 执行循环。

私有 `hb.dsh.stdio.v1` 增加 `run.tools`、`tool_call`、`tool_cancel`、`tool_result`，详见 [Schema](../api/dsh-worker.schema.json)。Go 绑定凭据/身份和执行工具，Node 只持有工具 schema 和结果。工具执行不阻塞控制读循环，取消后等待宿主确认子进程结束。模型调用和工具调用均不因投递失败重跑。

当前 `feishu_cli` 工具接受 `argv: string[]` 与可选 `stdin: string`；参数不包含账号、授权来源、工作区或凭据。参数数组通过匿名管道交给 `hb-lark`，不经过 shell，不放进系统 argv。宿主按 frontend/platform/app/tenant/kind/chat/thread/actor 完整来源精确授权。用户身份配置还必须匹配来源 actor，不能借用另一用户的令牌。

## CLI 配置与能力

在 DSH options 内配置：

```json
{
  "tools": [{
    "kind": "feishu-cli",
    "options": {
      "binary": "/usr/local/bin/hb-lark",
      "content_dir": "/app/feishu-cli",
      "state_dir": "/state/feishu-cli",
      "allow": ["whoami", "docs/**", "drive/**", "calendar/**", "base/**", "task/**", "im/**", "contact/**", "wiki/**", "sheets/**", "search/**"],
      "grants": [{
        "origin": {"frontend":"feishu-example","platform":"feishu","app":"app-example","tenant":"tenant-example","kind":"p2p","chat":"chat-example","actor":"user-example"},
        "account_file": "/config/feishu-cli-account.json"
      }]
    }
  }]
}
```

独立 0600 账号文件为 `{"app_id":"app-example","identity":"bot","secret_file":"/secrets/feishu-app-secret"}`。凭据从受限文件读取，通过匿名管道交给 CLI Credential Provider。CLI 不继承宿主账号、令牌环境变量或模型 Key；每个完整来源有独立持久 CLI home。命令观察器只记录命令路径、风险级别、成功/拒绝及时间，不记录参数、消息、身份或 API 原始响应。

官方 platform Restrict 策略将所有命令限制为 **read**，且仍须匹配 `allow`；没有风险标注的命令默认拒绝。写消息、创建/修改文档、创建机器人、登录、配置修改及任意 raw API 不在当前 Agent 开放范围。不能静默追加确认标志。官方 skills 的内容会描述更广能力，实际可执行范围以当前策略和服务端权限为准。

创建新机器人通过独立的可选 [BotFather 管理工具](BOTFATHER.md) 开放，使用专用创建接口、用户授权及配对流程。群创建、改名、群描述和公告通过 [conversation_group](../api/conversation-groups.md) 开放，普通工程聊天可直接调用，无需 `/`；它使用当前机器人的授权，兼容动态接入的工程群。这些工具各有写入权限与恢复记录，CLI 的读取策略不限制这些独立工具。

发送和更新当前会话的卡片通过独立可选的 [conversation_card 工具](CONVERSATION_CARDS.md) 开放。只读限制仅适用于 CLI；不能据此推断机器人创建或卡片工具只读。通用原生宿主及各工具说明已明确这一边界，旧会话保留历史并在新一轮更新能力声明。

官方 skills 与 affordance 从固定 CLI Go module 原样打包，保留 LICENSE 和来源校验信息；不全局安装到用户的 agent 配置。工具可按需调用：

```json
{"argv":["skills","read","lark-shared"]}
{"argv":["skills","read","lark-doc"]}
{"argv":["skills","read","lark-shared","references/lark-shared-output-contract.md"]}
{"argv":["whoami"]}
{"argv":["docs","--help"]}
```

宿主固定身份和默认 JSON 输出，模型不要传 `--as`、`--profile`、`--format` 等选择器。长输入使用 `stdin`；不支持 `@file` 读取宿主文件。单次 CLI 最长 30 秒，输出最大 128 KiB，超出后要求缩小查询或分页，不重试命令。

## 用户身份与权限

App ID/Secret 只提供 bot 身份。访问用户自己的文档/日历还需要服务端 scope 和该用户的授权，不能将 bot 空列表视为用户没有资源。机器人可通过自然语言请求调用已允许的 CLI 读取功能；无需新增聊天斜杠命令。

用户账号文件支持 `identity: "user"`、`open_id`、`user_token_file`、`scopes`；`open_id` 必须等于 grant actor，令牌为单独 0600 文件。官方 CLI 外部凭据模式禁用内置 auth/config 交互管理；本版只支持运营方明确配置的用户令牌；**浏览器 OAuth 流程、自动续期、DPoP 密钥托管和用户切换尚未接入**。在这些能力完成前不引导用户进行一个无法接续的登录。linux-node 首次部署仅配置 bot 读取能力，不扩大现有私聊白名单。

## 构建、部署与验证

运行 `python3 scripts/build-runtime.py --arch amd64` 生成 `.runtime/runtime-context-<hash>`，其中只有二进制、公共源代码/依赖和官方 skills。然后在目标机器上使用该目录执行 `docker build --pull=false`。具体数据映射见 [部署说明](../deploy/runtime/README.md)。

自动验证包括真实 CLI 分发器读取 skills/身份及写操作拒绝、精确来源隔离、参数选择器拒绝、DSH 原生 Agent 工具往返与结果持久化、工具运行时取消隔离、Channel API 的身份/稳定 UUID/撤回目标错误分类和禁止 fallback。所有自动测试使用模拟身份和独立临时状态。

这不是完整飞书自动化平台发布；写操作审批、用户 OAuth 和 Channel 流式/附件功能保持未完成。

另有可选 [MCP 适配器](MCP.md)，通过相同工具接口与 CLI 并存，单独绑定用户授权，不复用 bot 身份冒充用户权限。

本次验证：Go 46 项测试/子测试通过（含 linux-node PostgreSQL 独立临时 schema，`-race -count=1`），0 测试跳过/失败；Node 24/24 通过，`go vet` 和 TypeScript 检查通过。隔离真实 DeepSeek 原生 turn 成功读取官方共享 skill 并调用绑定 bot 的 `whoami`，两个工具结果均成功，最终回复符合探针预期；该探针没有向真实聊天发送消息，也没有执行飞书写操作。

linux-node 已更新到版本化扩展镜像；两个容器健康，当前进程飞书连接已确认，原有 succeeded/投递确认记录保留。容器内以 UID 1000、只读根文件系统实际读取官方共享 skill、列出 28 个官方 skills、确认绑定 bot 身份并验证写命令被隐藏/拒绝。新工具通过隔离原生模型验证；真实飞书聊天中使用新工具的端到端交互仍待用户发起，不能与此前普通私聊收发验收混淆。

## 旧会话新增工具与授权变更

宿主在原生 `agent/pre-step` 中对比当前准入工具、上次请求头和原生工具声明基线。工具增加、移除或 schema 变化时，通过 `startsRequestSeries` 开始新的原生声明序列，保留同一会话、历史、模型和推理设置。工具不变则沿用当前序列。此策略也修复旧版本失败请求已保存新请求头、但基线仍旧的状态，避免 addition-only 模式下所有工具被 deferred 导致 DeepSeek 400，以及旧声明保留已撤销工具。

新增三项原生内核回归覆盖：无工具会话新增工具、旧失败请求后的空基线恢复、带已撤销工具的旧基线恢复；同时检查历史保留、稳定工具不重复换序列及撤销后模型请求中无该工具。Node 总计 27/27 通过。隔离真实 DeepSeek 探针在此前触发 400 的合成会话中使用新 attempt，保留 `deepseek-flash`/high，成功调用一次合成工具，前后两次请求均为 HTTP 200。未重跑真实失败消息；生产会话修复在用户下一条新消息时生效，真实聊天使用工具仍待验收。
