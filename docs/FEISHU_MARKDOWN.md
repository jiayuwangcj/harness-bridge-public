# 飞书模型回复的 Markdown

新模型回复（工程 Agent、管理模型以及未标注来源的旧结果首次投递）使用
Card JSON 2.0，正文位于 `body.elements` 的 `markdown` 组件中；保持无标题、无底色。
飞书 JSON 1.0 的 Markdown 不支持表格，不能仅添加 `tag: markdown` 就获得
完整 Markdown 排版。依据：[2.0 更新说明](https://open.feishu.cn/document/feishu-cards/card-json-v2-breaking-changes-release-notes)、
[新版富文本组件](https://open.feishu.cn/document/feishu-cards/card-json-v2-components/content-components/rich-text)。

模型生成的外部图片语法继续转换为链接，不把 URL 当成飞书 image_key；实际图片
上传和发送走原产物流程。代码中的图片示例保留代码原文，不再因示例将整条模型
回复降级为纯文本。群/私聊共用渲染器，目标消息和话题语义保持不变。

内部投递渲染版本 16 对应此格式。0–15 的正文、卡片结构及分段规则冻结；
发送丢响应后仍使用原记录的版本、指纹与 UUID 重试。已送达的旧卡片不会自动
重发或改写。系统提示的颜色与交互卡片继续使用原有格式。

验证使用独立 SQLite 状态和模拟传输，覆盖 Markdown 表格、标题、任务列表、
链接、代码、Unicode 长回复、外部图片链接、旧版本重启重试与目标变化拒绝。
这些测试证明生成格式和恢复约定；客户端视觉效果仍需真实飞书查看，新格式
要求飞书客户端 7.20 或以上。

2026-11-17：飞书前端 416 项 race 测试（含子用例）及 `go vet ./...` 通过。
仅更新 linux-node 的主前端与 botfather，四个飞书连接及处理循环健康；三个后端容器和
worker-example 两个执行服务未重启。核对保留 87 条任务的原请求、attempt 和既有终态结果，
168 条历史投递的 UUID、指纹、首次发送时间及渲染版本保持不变。
未发送测试聊天或发起模型推理，真实客户端视觉验收仍待查看新回复。
