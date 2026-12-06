# 研究来源与版本基线

核对日期：2026-11-07。最初研究仅核对官方文档、GitHub 源码快照和 npm 元数据；后续开发已安装锁定的 DSH 原生 npm 包并运行本地探针。飞书/DSH 接入阶段已验证官方 Key 和两次最小真实推理；飞书凭据及 linux-node 真实长连接、业务私聊执行和 API 投递确认随后通过；群内 Agent 协作与豆包互调尚未真实验收。

## 工程来源

HB 独立实现桥接和调度。开发阶段以既有聊天桥的可观察行为作为功能参考。下列资料是各原生接口的上游来源。

## DSH 官方资料

源码快照 `fcc0ad462172522aaf5c93a7b2e01f6b9f0b0159`。以下契约须在实际开发锁定的发布包上复验，不能以 master 文档代替发布包兼容测试。

- [官方 README 与开发预览声明](https://github.com/deepseek-ai/deepseek-harness/blob/fcc0ad462172522aaf5c93a7b2e01f6b9f0b0159/README.md)
- [MIT License](https://github.com/deepseek-ai/deepseek-harness/blob/fcc0ad462172522aaf5c93a7b2e01f6b9f0b0159/LICENSE)
- [CLI profiles](https://github.com/deepseek-ai/deepseek-harness/blob/fcc0ad462172522aaf5c93a7b2e01f6b9f0b0159/apps/cli/README.md)
- [Agent API](https://github.com/deepseek-ai/deepseek-harness/blob/fcc0ad462172522aaf5c93a7b2e01f6b9f0b0159/packages/core/agent/README.md)
- [Session Controller](https://github.com/deepseek-ai/deepseek-harness/blob/fcc0ad462172522aaf5c93a7b2e01f6b9f0b0159/packages/api/session-controller/README.md)
- [ACP 协议与明确限制](https://github.com/deepseek-ai/deepseek-harness/blob/fcc0ad462172522aaf5c93a7b2e01f6b9f0b0159/packages/acp/acp/README.md)
- [SDK client](https://github.com/deepseek-ai/deepseek-harness/blob/fcc0ad462172522aaf5c93a7b2e01f6b9f0b0159/packages/sdk/client/README.md)
- [SDK protocol](https://github.com/deepseek-ai/deepseek-harness/blob/fcc0ad462172522aaf5c93a7b2e01f6b9f0b0159/packages/sdk/protocol/README.md)
- [SDK server](https://github.com/deepseek-ai/deepseek-harness/blob/fcc0ad462172522aaf5c93a7b2e01f6b9f0b0159/packages/sdk/server/README.md)

npm 初始元数据核对：`@deepseek-ai/dsh@0.2.2-rc.1` 的 latest/next 均指向该 RC，Node >=24.9.0；`@deepseek-ai/dsh-sdk-client@0.2.2-rc.1` 引用相同 CLI 版本。开发实现锁定实际运行依赖于 `package.json` 和 `package-lock.json`，原生 Agent/API 探针验证的是安装包而非源码快照。没有全局安装 CLI。真实模型及 SDK 测试的区别见 [接入记录](FEISHU_DSH.md)和 [功能状态](PARITY.md)。

## 飞书与服务商接口

- [官方长连接指南](https://open.feishu.cn/document/ukTMukTMukTM/uYDNxYjL2QTM24iN0EjN/event-subscription-configure-)
- [官方卡片回调接收指南](https://open.feishu.cn/document/event-subscription-guide/callback-subscription/receive-and-handle-callbacks)
- [官方 Node SDK](https://github.com/larksuite/node-sdk)
- [官方 Go SDK v3.12.2](https://github.com/larksuite/oapi-sdk-go/tree/v3.12.2)：实际安装包的事件结构、WebSocket 生命周期和回复 API 契约复验；回复 UUID 去重期限取自该版本生成文档。
- [DSH 官方 API-key 插件](https://github.com/deepseek-ai/deepseek-harness/blob/master/packages/llm/llm-deepseek-api-key/README.md)：与本地 `0.2.2-rc.1` README/类型契约核对，认证使用官方 Key。
- [DeepSeek 官方模型表](https://api-docs.deepseek.com/quick_start/pricing/)与[1017 发布说明](https://api-docs.deepseek.com/news/news261017/)：本次 `deepseek-flash` 对应 V4.1-Flash-1017，实际带认证 `/models` 查询和原生推理分别通过。
- [飞书话题群说明](https://www.feishu.cn/hc/zh-CN/articles/360049067735-%E4%BD%BF%E7%94%A8%E8%AF%9D%E9%A2%98%E7%BE%A4)
- [DeepSeek 用户余额接口](https://api-docs.deepseek.com/api/get-user-balance/)

共享 CI 通知规范来自 workspace 的管理文档；它不构成业务代码移植，也不意味着已经配置本工程 CI 自动通知。

## 飞书扩展（2026-11-07）

- [Bot @Bot / Agent @Agent 官方协作指南](https://open.feishu.cn/document/mcp_open_tools/integrating-agents-with-feishu/agent-at-agent-for-complex-tasks)、[消息接收事件](https://open.feishu.cn/document/server-docs/im-v1/message/events/receive)与[发送内容结构](https://open.feishu.cn/document/server-docs/im-v1/message-content-description/create_json)：已读取官方 `.md` 内容，核对 include_bot 权限、发送者类别及富文本 mention；已实现[首版一跳协作适配](FEISHU_AGENT_COLLABORATION.md)，并在锁定 SDK 上用模拟传输验证；不代表豆包真实互调已验收。
- [独立 Channel SDK v0.1.0](https://github.com/larksuite/channel-sdk-go/tree/v0.1.0)：公开 Channel/RawClient/身份接口，已核对内存接收队列与发送去重参数边界。
- [官方 CLI v1.0.99](https://github.com/larksuite/cli/tree/v1.0.99)：Go credential/platform 扩展、read 风险策略与官方 skills/affordance；公共内容随镜像打包并保留 LICENSE。
- [官方 MCP Go SDK v1.8.0](https://github.com/modelcontextprotocol/go-sdk/tree/v1.8.0)：客户端协议协商、工具目录/调用、Streamable HTTP JSON/SSE；禁用自动 multi-round-trip 与流重连，传输层限制调用重提交。
- [飞书远程 MCP 工具集](https://open.feishu.cn/document/mcp_open_tools/supported-tools)和[个人服务授权说明](https://open.feishu.cn/document/mcp_open_tools/end-user-call-remote-mcp-server)：工具范围、服务链接为个人凭据、有效期和个人托管链路下线提示。页面纯 Markdown 入口为同路径追加 `.md`。
