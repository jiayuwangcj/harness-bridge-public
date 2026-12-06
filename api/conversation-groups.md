# 原生 Agent 群操作

`hb.conversation-group.v1`，端口 `port.ConversationGroups`，宿主工具 `conversation_group`。
所有执行 Harness 通过 `ToolSource.Bind(Invocation)` 获得同一工具，不按模型判断群管理意图。

| action | 模型参数 | 行为 |
| --- | --- | --- |
| get | field | 读取当前群的 name/description/announcement |
| set | field, value | 修改当前群字段，公告只维护工程信息段 |
| create | value（群名） | 当前机器人创建私有群，加入已授权本人并设置机器人管理员 |
| status | operation | 由新 Agent 查询原操作；元信息未知时只读核对，已建群登记失败时只补本地登记 |

来源、原生父任务及 attempt、操作 ID、凭据由宿主绑定；参数不接收聊天 ID、应用 ID、其他用户或节点密钥。`POST /v1/conversation/groups` 与已有管理/卡片网关共用监听及认证，不需要新增中心服务。托管机器人由管理器按完整 frontend 分发，再由入口核对实际父任务、当前授权及完整 Origin；节点只知道网关凭据，不复制各机器人 App Secret。工具可见性不是权限授予。

网关、HTTP 客户端和 SDK 均禁止重定向及写入重放，稳定 UUID 只用于平台去重而非盲目重试。写前使用既有 `hb_feishu_group_operations` 持久卷记录 intent，`/group` 与原生工具共享互斥及未知字段保护。状态为 writing/succeeded/rejected/unknown；建群 ACK 已确认但本地登记未完成时为 created。此时 status 仅恢复登记，不再调用建群 API。建群响应丢失且无群 ID 时无法证明平台结果，保持 unknown，需先在飞书核对，不能自行创建另一个群来恢复。新建群不复用私聊或当前群的目录和会话。

配置工具 kind=`conversation-groups`，options 的 endpoint/token_file/ca_file/allow_insecure_http 与既有宿主网关一致。可用 routes 数组按精确 frontend 覆盖网关（适用于主入口和托管入口共用执行节点）；其余来源使用默认网关，由宿主拒绝未授权来源。配置通过 app 工具注册表组合，不依赖 Hub/PostgreSQL。

Codex 0.167.0 的验证基线 schema 只在 thread/start 声明 dynamicTools。工具集变化时，读取原 HB 会话完整原文并注入新 HB 原生线程，保留旧线程和逻辑绑定，不调用旧模型生成总结、不重放历史动作。超过已有完整载入上限或无法核对目录/活动时，明确失败且不提交新输入；不静默截断历史。Provider 启动时检查 app-server `initialize` 和只读 `model/list` 基本功能，不按 CLI 版本字符串拒绝。参考 [Codex App Server](https://learn.chatgpt.com/docs/app-server)；版本差异以本地 experimental schema 验证为准。

建群使用锁定飞书 SDK v3.12.2 的 CreateChat：`user_id_type=open_id`、`set_bot_manager=true`、稳定 uuid、私有群、owner/user_id_list 均为已配对用户。参考 [飞书创建群](https://open.feishu.cn/document/server-docs/group/chat/create)。应用创建群权限仍由飞书实际决定。
