# Antigravity 适配边界

适配器由主机白名单传入工作目录，使用普通部署用户调用原生 CLI；接收的交接原文只作为
历史观察传入，不通过恢复工具或原模型重跑旧任务。版本探测必须有期限。

逻辑会话以完整 Origin、实际工作路径和 session 的摘要绑定原生 conversation；同一任务
的重复调用必须匹配 attempt 和原请求指纹。旧版本 conversation 的额外元数据可能为空，
其已持久化映射键仍是授权依据；非空元数据必须一致。新的执行同时保存这些绑定字段。

## 文本与活动

`step_update.text_delta` 是流式增量，不是独立消息。仅当原生 step_type 为
agent_response、具有合法 step_index 且 conversation 匹配时，将其按块合并成可见预览。
thinking、工具、未知类型及缺少块身份的增量只记录 Activity。共用 textstream 每秒最多
持久一个有界累计快照，DONE/result 强制刷新剩余正文；不写 Observe.Progress。

最终 result.response 原样保留换行、Markdown 和字面量转义，单独投递完整总结。
不把 `\\n` 全局替换，不把预览拼回最终正文。Activity 不携带文本、不延长执行时限。
原生契约见 [Headless mode](https://antigravity.google/docs/cli/headless/)。

`agy models` 列出具体模型变体。目录只在 CLI 的模型 ID 后缀和显示名称都标明同一强度时，
公布该变体的强度并按原生型号前缀归为同系列。切换时按 `low`、`medium`、`high`、`xhigh`、`max`
找最近的可用变体，等距取较低档；实际保存的型号和强度从下一轮生效。模型切换收据与设置一起持久保存，
重复操作返回原收据。运行中的任务保存会话和用量时保留最新的下一轮设置。终态 `result.error` 中的
模型选择错误和强度冲突转换为固定诊断码，原始错误正文留在原生侧。

## 离线导出

`ExportContext` 读取本机 CLI 的 `brain/<conversation>/.system_generated/logs/transcript_full.jsonl`，
默认目录为部署用户的 `~/.gemini/antigravity-cli/brain`，可以通过绝对 `history_dir` 配置。
只选择当前授权映射绑定的会话，不扫描其他会话，不调用 CLI、模型或工具。普通 transcript
会截断工具参数和结果，所以不能代替 full 文件；full 缺失或声明截断时明确拒绝。

导出保留用户输入、助手可观察回复、工具调用及工具结果的原始字段、顺序和时间。
系统提示、隐藏推理、账户和凭据字段不导出。读取限制为 64 MiB，导出上限为 32 MiB；
损坏、未知格式、过大、链接路径或正在运行的同作用域会话均拒绝，不伪造空历史。
旧映射不存在时返回空快照，已有映射但文件缺失时返回未找到，两者不能混同。

节点现有 ContextArchive 负责按稳定操作 ID 固定快照、分页、摘要及重启后的复用；
更换调用方不能跨 Origin、工程路径或会话读取另一份档案。导出本身不修改原生日志。

测试使用假 CLI 和独立临时状态，覆盖任务去重、原生会话续接、原样换行及无短消息，
以及离线导出、旧绑定、来源隔离、运行保护、损坏、截断和链接拒绝。
