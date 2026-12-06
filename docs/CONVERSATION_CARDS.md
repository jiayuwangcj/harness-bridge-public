# 会话卡片工具

`hb.conversation-card.v1` 是可选的前端能力。独立直连节点和 Hub 都使用同一工具接口；新增聊天平台实现 `port.CardTransport`，不在协调器按平台或模型名称分支。

模型通过本工具撰写的卡片使用默认底色，HB 程序提示按一般信息浅蓝色、警告浅橙色、异常浅红色区分；标题只写事项，不加来源前缀。来源判定及重试兼容见 [MESSAGE_SOURCES.md](MESSAGE_SOURCES.md)。

模型工具 `conversation_card` 支持 `send`、`update`、`status`。卡片包含正文、可选标题以及最多三个 HTTPS 链接按钮。按钮用于打开链接，不支持动作回调、图片上传或原始卡片 JSON。使用示例：

```json
{"action":"send","card":{"title":"机器人授权","text":"请完成授权后继续。","buttons":[{"text":"打开授权页面","url":"https://example.com/authorize"}]}}
```

`send` 返回不透明 `handle`；`update` 传入此 handle 和完整替换的 card；`status` 传入卡片 handle 查看最近一次操作，或传入 operation ID 查看特定操作。模型不接触平台消息 ID，不可选择其他接收人、聊天、应用、租户或话题。

## 授权和投递约定

宿主根据 task ID、attempt 和 tool call ID 生成稳定操作 ID，绑定完整八字段 Origin。前端根据已有精确路由和真实父任务再次核对，拒绝伪造 attempt、跨来源操作和委派子任务；新写入仅接受 dispatching/accepted/running 父任务。每个父任务最多 12 次修改。卡片更新仅允许操作由本工具在相同完整来源下创建的卡片，不能更新普通自动回复或任意平台消息。

前端 SQLite 的 `hb_card_operations` 在网络发送前持久化请求与 sending 状态，之后分别记录 delivered、rejected 或 unknown。delivered 只表示平台接口已确认，不表示用户已读。重复操作 ID 返回已有记录；相同 ID、不同内容返回冲突。进程重启将未确认 sending 转成 unknown，不重发模型、工具或消息。HTTP 不跟随重定向，SDK 也被限制为每次操作至多发出一次修改请求。

返回 unknown 后应先查询原 operation，不得更换调用 ID 重发。不确定的更新会阻止该卡片继续被覆盖，保留人工核对空间；当前未实现自动平台读回对账。其他卡片与最终结果投递不因此排队等待。同一卡片更新串行，网络等待不持有全局数据库锁。真实平台消息 ID 和正文只留在私有状态中，不进入公开诊断。

飞书实现使用固定版本 Channel SDK 的 Reply/Patch 接口，目标来自父任务原始消息及已持久化发送收据，保留话题目标。正文沿用当前图片语法修复；链接按钮和标题由结构化字段生成。操作区显式使用 `layout: flow`，按钮按内容宽度横向排列，空间不足时换行；会话列表使用摘要右侧的 `div.extra` 按钮，避免每个选择独占一行。两种结构均由锁定 SDK 支持，参见[官方按钮示例](https://open.feishu.cn/document/common-capabilities/message-card/add-card-interaction/interactive-components/button?lang=zh-CN)。单卡正文上限 12,000 UTF-8 字节，标题 300 字节，总渲染体上限 28 KiB，过大时拒绝发送。

## 配置

将[工具示例](../config/go-conversation-cards.example.json)加入 DSH 的 tools。前端 options 加入：

```json
{"cards":{"listen":"0.0.0.0:8083","token_file":"/secrets/conversation-card-token","allow_insecure_http":true}}
```

独立生成至少 32 字符的 token，保存为 UID 1000、0600 文件，并通过[可选 Compose 配置](../deploy/runtime/compose.cards.yaml)分别只读挂载。HTTP 只用于显式可信私网，不发布主机端口；跨信任网络配置 TLS 证书和密钥。授权仍以已有前端 routes 和工具 origins 为准。

`feishu_cli` 继续仅提供读取，`conversation_card` 提供当前会话卡片写入，`botfather` 独立提供机器人创建与配对。容器根文件系统只读不等于这些工具只读。旧会话下一条新消息会接收更新后的工具说明与系统提示；历史任务不会被重跑。

官方契约：[回复消息](https://open.feishu.cn/document/server-docs/im-v1/message/reply)、[更新应用发送的卡片](https://open.feishu.cn/document/server-docs/im-v1/message-card/patch)。平台权限与发布状态仍以实际 API 结果为准。

## 密码框显示测试

运维可以在部署主机运行 `hb-feishu-password-demo`，使用仅含一个授权来源的私有 Feishu 前端配置、
获准测试的真实任务和 attempt，原地回复一张固定 JSON 2.0 密码框卡片。程序使用该任务对应的
机器人身份和真实回复锚点，复用会话卡片的来源校验和发送 UUID。测试使用 `HB-TEST`，卡片仅验证
遮挡显示，不设置表单提交或回调。普通发卡按钮按内容宽度排列，窄屏时自动换行。

在独立私有状态目录保存 `password-demo.sqlite` 和投递收据。相同任务与 attempt 对应固定操作；
使用 `-status` 查询原收据。结果未知时按原操作核对。工具只需部署独立可执行文件，使用现有
Hub 任务查询和飞书回复接口，无须重启执行节点或聊天入口。

## 验证

自动化覆盖精确来源、创建和更新、调用去重、未知状态及恢复。实际客户端的渲染效果和回调需要使用自己的测试应用核对。
