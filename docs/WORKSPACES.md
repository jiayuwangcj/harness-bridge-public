# 显式工作路径绑定

工程任务必须绑定执行节点上的实际工作路径。尚未绑定工程时，普通任务、附件和历史任务都不会入队；入口会提示先绑定。主机授权的工作区代号只是候选目录，不代表聊天已选择该目录。

2026-11-10 边界：不提供跨节点工程迁移。未绑定工程时可先选择执行位置；绑定后
`/agent` 只列出并允许工作区所在节点、同一工作副本的 Agent，不因切换恢复另一个工程目录。
不同 worker 的同机关系以授权工作区的规范资源标识及实际路径证明，不猜测节点名称。
独立副本不是可切换的同一工程，具体规则见 [Agent 交接](AGENT_HANDOFF.md)。

启用[自然语言管理](NATURAL_LANGUAGE.md)后，首次尚未绑定工程时可以发送“/ 切到 worker-example，使用 HB 工程目录”，或“/ 列出可用工作路径”。普通消息直接交给当前工程 agent。以下首次选择的快捷命令继续可用。

```text
/agent cx
/workspaces
/workspace harness-bridge
/workspace
/status
```

`/workspaces` 显示当前节点为该来源授权的工作区代号和实际绝对路径；`/workspace 代号` 或 `/workspace 列表中的绝对路径` 完成绑定，`/path` 同义。命令后的整段内容作为路径，支持路径中的空格。不能通过聊天指定未在主机配置及对应 grant 中授权的任意路径。

启用[会话选择](SESSION_SELECTION.md)后，绑定目录时会检查已有历史，有历史则先询问继承哪一条；选择前工程任务等待，不反复新建。

绑定可以切换，当前会话必须没有排队、运行、暂停或待核对的任务。先使用 `/stop`、`/cancel` 或核对真实状态，不能通过换目录绕过未知执行。先到达的绑定命令在后到达任务入队前生效；停止、steer 和查询仍走独立处理路径。

每个目录拥有独立的会话映射和模型设置；返回此前目录时恢复该目录已有映射。已执行任务的结果仍按原来源与原请求投递，不重新运行。绑定持久化，入口重启保留；工作区授权撤销后不再使用旧选择。

## Codex 执行语义

执行上下文等价于在绑定目录运行：

```sh
cd /configured/project
codex --yolo
```

实现继续使用 app-server，以保留停止、steer、进度和真实执行对账。新建、恢复线程都显式传入 `cwd`、`sandbox="danger-full-access"`、`approvalPolicy="never"`，每一轮再显式传入 `cwd`、`sandboxPolicy={"type":"dangerFullAccess"}` 和无需审批策略。线程返回的实际目录、沙箱及审批策略必须一致，否则在提交模型任务前报错。

工作路径决定 cwd；YOLO 使用当前普通用户本身的文件与网络权限，不提供目录沙箱，也不把服务改为 root。飞书身份、机器人管理、卡片等宿主接口仍核对来源和授权。项目的 AGENTS.md、原生 skills、MCP 与账户仍使用当前用户的 Codex 配置。

## 调用约定

- `Request.workspace` 是节点工作区代号，`Request.workspace_path` 是显式绑定的规范化绝对路径。
- 节点描述的 `Workspace.path` 发布主机解析后的真实路径；`Capability.requires_workspace_path=true` 声明入队必须携带路径。中心在入队前验证路径已显式给出且与节点描述完全一致，执行节点再次对照本机白名单和实际目录。缺少或不匹配时不入队、不调用模型。
- `Node.management=hb.agent.v1` 声明节点级管理能力。`workspaces` 管理操作只查询已授权的一个工作区，不依赖 Provider 的管理实现，DSH 节点也能返回路径。
- `session_busy` 查询完整会话的所有非终态任务，不依赖最近 200 条任务列表，避免漏掉较旧的 unknown 活动。
- `Grant.workspaces` 和入口的 `workspaces` 配置列出可切换的其他工作区；使用 `WorkspaceSession(base, workspace)` 派生不同目录的逻辑会话，不在核心按 Harness 名称分支。
- 入口可使用显式 `binding: {"workspace":"project-a","path":"/configured/project-a"}` 预配置绑定；默认不填，要求用户选择。备用执行目标在 `targets[].workspaces` / `targets[].binding` 独立配置，不能把 linux-node 的容器路径套用到 worker-example。

新增目录时，在目标节点的 `node.workspaces` 配置绝对路径及资源身份，同时在对应入口 route/target 和 Hub grant 的 `workspaces` 列表授权；托管机器人通过 owner/target 的同名字段继承候选。不要直接重定义已有代号的工程含义，使用新代号保持会话和资源锁可区分。

## 递归目录授权

需要覆盖整棵目录树时，可在节点配置中把一个工作区标为递归根：

```json
{"id": "workspace", "path": "/srv/workspaces", "resource": "worker-example-workspace-tree", "recursive": true}
```

- 递归根不展开子目录配置；入口可在其下按唯一目录名或绝对路径解析现有及以后新建的目录。
- 每个子目录派生独立工作区代号（`dir-...`）和逻辑会话，目录间会话隔离，绑定重启后保留；显式配置的项目代号优先匹配，不改变其原会话。
- 入队和节点执行都重新校验规范化路径：拒绝 `..`、根外路径、经符号链接指向根外的目录，以及配置根被替换为链接的情况。
- 每个规范目录单独占用工程锁；调度在同一事务内按配置的物理资源及相对路径核对目录重叠。独立目录可并行，同目录和父子目录互斥；不同挂载路径使用相同物理资源标识时仍互斥，不凭相同绝对路径猜测共享磁盘。Hub、入口和执行节点必须使用兼容版本。
- 按名称解析时要求整棵根内唯一匹配；同名目录多于一个时返回冲突，不能自动选择。

2026-11-14 隔离验证：全量 `go test -race ./...`、Node 测试和 `go vet ./...` 通过，覆盖子目录派生会话、路径越界与符号链接拒绝、根/显式项目共享锁、跨来源拒绝、管理只读解析及前端自动绑定。真实部署与群绑定结果另行记录，不以隔离测试替代线上验收。

CC 并发通过节点 `slots` 和可选共享账户资源池配置，不改变目录的会话作用域。原生 Claude 会话同时绑定完整来源、目标、逻辑会话及实际 cwd；不同目录拥有独立原生会话和 run，停止只作用于原 task/attempt。工作区锁是协作调度约束，YOLO 模式仍拥有当前普通用户权限，不能约束 Agent 主动在 cwd 之外写文件。

修改节点并发和资源配置须在该节点无已派发、运行或未知任务时进行。注册事务更新节点槽位容量，并刷新 queued 任务的目录及账户锁，保留原请求、attempt、顺序和会话；运行及未知调用不自动改写。共享账户池在多节点使用同一资源标识和容量，避免每台节点各自放大同一账户限额。

## 验证

155 项 Go race 测试通过，`go vet ./...` 通过。新增验证覆盖：未绑定不提交、路径不匹配在入队前拒绝、绑定持久化、运行中拒绝切换、目录会话隔离、节点级查询无需 Provider 管理接口、跨用户/话题授权与每轮 YOLO 参数。

原生语义参考：[OpenAI Codex CLI](https://learn.chatgpt.com/docs/developer-commands?surface=cli)、[Codex app-server](https://learn.chatgpt.com/docs/app-server)。
