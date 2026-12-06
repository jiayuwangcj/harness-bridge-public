# hb.artifact.v1 — 任务产物、原生附件及签名外链

产物是完成任务明确引用的输出文件，不是工程目录或会话迁移。节点、聊天出口和公共
下载分别通过 `Artifact`、`ArtifactTransport`、`ArtifactPublisher` / `ArtifactGateway`
组合；不根据 Codex、Claude Code、DSH 或机器人名称分支。Hub 为可选组件。

## 节点契约

继续使用认证 `POST /v1/agent`，包含完整 Origin、target、workspace、session。
节点再次读取原 task/attempt 收据并核对授权实际 cwd；task ID 和产物 ID 不授予权限。

| action | arguments | 返回 `AgentResponse.data` |
| --- | --- | --- |
| `artifacts_info` | `{}` | 实际 version、read、max_bytes、max_items、page_bytes；不支持的节点明确拒绝 |
| `artifacts` | `{task, retry?:false}` | `ArtifactManifest`：version、task、attempt、text、artifacts、issues |
| `artifact_read` | `{task, artifact, offset}` | `ArtifactPage`：version、artifact、offset、data |

`Artifact` 字段为 version、id、name、media_type、size、sha256；没有可访问的主机路径。
ID 和 SHA-256 为 64 位小写十六进制。单产物 1 字节至 256 MiB，每任务最多 8 件。
`data` 是至多 64 KiB 原始字节的 JSON base64；客户端必须核对完整元数据和精确偏移，
最后验证完整文件的 SHA-256。重复页必须逐字节一致，确认偏移表示已落盘字节数。

节点在发布终态前捕获正文中明确的本地 Markdown 图片/文件链接，代码片段、代码块、
网络 URL、源代码行号链接和普通正文路径不导出。只允许白名单 cwd 内的常规非空文件，
使用受限文件根读取，拒绝越界及越界符号链接、凭据和版本库内部路径、常见私钥扩展和特殊文件。
工程内 `.private`、`.runtime` 等输出目录可以保存明确引用的产物，不因目录名隐藏而拒绝。
快照为普通用户私有文件，元数据及清单在该节点 journal SQLite；成功快照不可变。
`Result.output.artifact_manifest` 是可选宿主字段，原始正文及真实执行状态保留。

老任务可由新调用方通过 `artifacts` 读取原结果并捕获文件，不需要旧模型或原生会话。
`retry:true` 仅补捕获此前失败的文件，已成功产物不重新读取变化后的原文件。
导出错误不把已证明成功的模型执行改成失败；投递状态独立记录。

## 可选下载网关

认证 `POST /v1/artifacts` 接受 `ArtifactPublication`：

```json
{"version":"hb.artifact.v1","task":"original-task","attempt":"original-attempt","origin":{},"action":"import","page":{"version":"hb.artifact.v1","artifact":{},"offset":0,"data":"base64"}}
```

调用者必须是原来源 frontend；服务查询原任务并核对 Origin、task、attempt 及真实终态。
`action` 为 `import`（逐页归档）、`link`（重签已归档产物）或 `revoke`（撤销外链）。
响应 `ArtifactPublicationStatus`：version、id、offset、complete，以及可选 url、expires、revoked。
长度和摘要核对完成后才能 complete=true 或签发 URL。丢响应重复原页不重新运行任务。

公网下载只开放配置 `public_base_url` 的路径，GET/HEAD 使用产物 ID、过期时间、
访问模式和 HMAC 签名，不开放目录列表或原路径。签名绑定不可变摘要，支持 Range/ETag，
默认 24 小时有效，可配置 60 秒至 7 天。撤销持久化且不能用刷新链接重新启用该产物。
只对安全的图片及纯文本启用 inline；HTML、SVG 等作为下载，附加 sandbox/nosniff。
归档完成后，原节点离线不影响已发布文件；尚未归档的文件需要源节点恢复。

## 飞书投递与恢复

文本投递先持久化附件队列，不等待上传；两个独立产物 worker 不占用工程执行槽，
不阻塞停止、自然语言纠错或管理查询。读取字节后使用该入口机器人的身份上传，
再以 `image_key` / `file_key` 和原消息/话题回复，UUID 固定。

上传前保存意图。上传响应丢失或中断后为 unknown_upload；显式恢复允许重新上传
已缓存原字节，可能留下未引用的上传资源，不重跑模型。得到上传 key 后持久保存，
发送丢响应只使用同 key、同内容、同 UUID 恢复。超过 55 分钟的不确定发送保留保护，
不以新 UUID 自动重发。已确认投递的附件不会在恢复、刷新外链或重启后再次发送。

`/artifacts [status|recover|link|revoke] [任务ID]` 及自然语言管理使用相同宿主入口。
不指定任务时读取本窗口最近队列；首次恢复也可查询当前目标最近带本地文件引用的终态任务。
跨来源拒绝；队列、缓存、上传、原生发送、外链发布各自保留证据。

飞书接口依据锁定 Go SDK v3.12.2 验证，上传图片采用 message 用途，文件使用 stream。
原生图片限制 10 MiB、普通文件 30 MiB；不满足原生图片格式/尺寸条件时按文件处理，
超过原生文件限制时仅提供已配置外链，不伪称附件已发送。服务商上限不等于 HB 缓存上限。

官方契约：[上传图片](https://open.feishu.cn/document/server-docs/im-v1/image/create)、
[上传文件](https://open.feishu.cn/document/server-docs/im-v1/file/create)、
[回复消息](https://open.feishu.cn/document/server-docs/im-v1/message/reply)。
