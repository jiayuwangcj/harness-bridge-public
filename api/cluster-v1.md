# hb.cluster.v1 — 受授权的集群状态

`POST /v1/cluster/status` 使用已有 TLS/Bearer 认证，输入 `ClusterOperation`：

```json
{"version":"hb.cluster.v1","id":"stable-read-operation","origin":{"frontend":"frontend-example","platform":"feishu","app":"app-example","tenant":"tenant-example","kind":"p2p","chat":"chat-example","actor":"actor-example"}}
```

Hub 配置 `cluster_read_origins` 为完整、精确匹配的管理来源，默认空。前端凭据只能使用自己的 Origin，不能携带 parent/attempt。节点工具使用同一契约，并由宿主补入 `parent` 和 `attempt`；Hub 核对该节点当前活动的根任务、attempt、完整 Origin，拒绝结束/unknown 的父任务及委派子任务。此权限不扩大普通任务授权或跨机器人控制权限。直连模式不启用集群能力。

`port.ClusterInspector` 与 `port.ClusterSnapshotReader` 分隔传输/授权和数据读取；HTTP 客户端及 `cluster` tool factory 分别适配。快照包含版本、中心 revision、采集时间、20 秒心跳新鲜度标准、节点/provider/工作区、真实 `hb_claims` 分配和工程锁、全量任务状态计数、最多 100 条活动明细（带截断标识）、最近 20 条任务元数据、入口任务/待投递计数。资源池容量和占用是调度单位。入口统计来源于任务/投递；没有任务的入口和实际聊天长连接需另查部署诊断。

节点和任务视图只选择管理所需字段，不返回管理 URL、节点 incarnation、认证、用户/聊天/话题标识、输入正文、模型结果或原生 session/run ID。工作区路径来自管理员节点注册，可由受授权管理方查看。

数据库使用同一只读 repeatable-read 事务；不分配 revision、不抢占/释放资源、不创建任务，不在事务中调用 provider 或外部 API。状态查询没有写副作用，稳定操作 ID 用于关联调用，重复查询会读取新的快照。连接中断、丢响应、数据库失败后，新 agent 可用独立前端 `/cluster` 查询，或在已授权新根任务中重新调用 `hb_cluster`。旧任务状态保持，不以查询失败推定空闲。

飞书 `cluster_status: true` 仅控制快捷入口及规划器工具是否提供；真正权限仍由 Hub 的精确来源配置决定。自然语言全局状态查询和 `/cluster` 走同一实现，五秒超时且独立于工程队列。宿主回执持久化后，投递失败仅恢复回执，不重复规划或查询。需要诊断、配置、代码或部署的请求交给已绑定的管理工作区。
