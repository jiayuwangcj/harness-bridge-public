# Bot management v1

`hb.bot-management.v1` 为可选的管理工具协议，不进入任务调度协议的平台分支。模型只能提供 action/alias；宿主从真实工具调用补充 parent、attempt 及完整 origin。

## 传输

`POST /v1/bots/operations`，`Authorization: Bearer <独立管理服务凭据>`，JSON 请求：

```json
{
  "version":"hb.bot-management.v1",
  "action":"begin",
  "alias":"research",
  "parent":"task-synthetic",
  "attempt":"attempt-synthetic",
  "origin":{"frontend":"front-synthetic","platform":"feishu","app":"app-synthetic","tenant":"tenant-synthetic","kind":"p2p","chat":"chat-synthetic","actor":"user-synthetic"}
}
```

`action` 为 `begin` / `status` / `cancel` / `authorize`，仅 status 可省略 alias，表示列出当前来源的记录。`authorize` 为已有托管应用请求增量权限，不能接受模型指定 app ID、scope 或 URL。管理服务从可信 TaskClient 查询父任务，核对 ID、attempt、完整来源、活动状态及非委派任务；客户端声明不能替代查询。

成功响应为 `{"version":"hb.bot-management.v1","bots":[...]}`。每项含 alias/state；待授权时含 verification_url/expires，待配对时含 pairing_command/pairing_expires/bot_url，已配置时含 connection。结果没有 App Secret、device code、前端凭据或主机路径。响应 `Cache-Control: no-store`；链接和配对码仅发送给已绑定的管理会话。

HTTP 400/403/404/409/503 分别为 invalid_request / forbidden / not_found / conflict / unavailable；原始平台响应、凭据和网络错误不透传。请求有大小、时间限制，禁止重定向；客户端不因失去响应重新提交。后续按相同 alias 查询，不另起 alias 恢复创建。

## 状态与接口

正常阶段 `creating → awaiting_authorization → authorized → pairing → configured`。`configured` 是配置保存证据，connection 是当前进程连接观察；均不等于执行或投递完成。另有 unknown、expired、denied、cancelled、pairing_expired、unsupported。

`(完整 origin, alias)` 是持久创建标识，每来源最多一个未完成接入。begin 先保存创建意图再调用上游；中断或丢失响应保持 unknown，不再次调用 Begin。轮询只恢复既有 challenge。expired/unknown 在人工核对并显式取消前也阻止其他 alias 创建。取消只终止本地未完成接入，不撤销或删除上游应用。

`port.BotProvisioner` 负责 Begin/Poll；`port.ManagedBotConnector` 负责 Identity/Enroll/Run/Connection/URL。`port.ManagedBot` 是服务内部私有记录。平台适配器实现这些接口；管理器不按平台或模型名称分支。执行目标、工作区、接入端点和凭据路径由管理员配置，模型不能指定。

可选 `port.BotAuthorizationProvisioner.BeginAuthorization` 返回固定到原应用的手机确认链接，`port.BotPermissionReader.BotPermissions` 只读核验平台实际授权。独立 `permissions` 返回 operation/state/required/missing/checked_at，待确认时带 verification_url/expires。申请先保存意图、再调用上游；丢响应通过 status 及后台原 device code 轮询/原应用权限读取接手，不重发未知申请。仅实际 tenant scope 获批记 granted；读失败记 check_failed，选错应用记 app_mismatch，不采纳返回的其他应用凭据。过期或拒绝后显式 authorize 可发起新确认；不会改变原创建状态或重跑任务。权限查询与 ingress 使用独立 worker，连接持续运行时也可核验。

完成来源配对后，管理器原子写入 `hb.access.v1` 私有凭据/精确 ACL 投影。`coordinator.FileAccess` 按请求读取，禁用节点身份创建和静态身份覆盖；既有静态身份的认证不依赖可选文件可用。注册日志与投影需完整持久保存；跨主机中心注册数据库、自动未知结果导入及运行中应用删除/停用不在 v1 范围。
