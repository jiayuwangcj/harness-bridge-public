# Claude Code

Claude Code 通过独立 Go `Provider` 注册为 `claude-code`，能力为 `agent.claude-code.turn.v1`。协调器、工作区锁、Hub/直连接口不按提供者名称分支。worker-example 的原生循环由锁定的官方 Claude Agent SDK **0.3.237** 和 Claude Code **2.1.237** 执行；linux-node 虚拟 CPU 未暴露 AVX，显式使用官方 SDK **0.2.112** 与 Node.js 版 Claude Code **2.1.112**（配置 `runtime: "node"`）。两组官方运行时均通过相同的执行、MCP、停止和原生会话测试，不引入第三方改版。Go 适配器负责授权、调用意图、控制、工具绑定和恢复。示例见 [go-claude-code-node.example.json](../config/go-claude-code-node.example.json)。

工程任务必须显式绑定主机白名单内的真实 cwd。普通用户进程使用原生 `bypassPermissions`，保留工程 CLAUDE.md、技能和原生文件/命令工具；不会读取个人 Claude 登录配置或其他实例的原生历史。每个提供者使用独立的原生配置目录，HB 工具经 SDK MCP server 绑定到原任务，聊天参数不能选择其他凭据或来源。

默认 `runtime: "native"` 在 Linux x64 上先检查 AVX2；不支持时拒绝注册执行能力，避免 `--version` 成功而实际启动卡住。`runtime: "node"` 是显式的官方兼容配置，不自动切换运行时或模型。同一个状态目录记录并锁定运行时，不能跨运行时沿用原生映射。linux-node 的终端 `claude` 也由普通用户目录下的 Node.js 与官方 CLI 驱动，不依赖 root 安装或重启虚拟机。启动卡住的上游同类记录见 [官方问题追踪](https://github.com/anthropics/claude-code/issues/87739)。

目前支持文本工程执行、同一完整来源/目标/逻辑会话/工作路径的原生上下文继续、停止、状态、用量、下一轮模型配置、新建会话及独立手动压缩任务。停止确认仅代表原生接受控制；只有取得原生中断结束结果才能报告取消。尚未提供运行中 steer/追加、图片和文件上传、外部会话导入、订阅余额及自动额度恢复；这些能力不在描述符中声明。新消息仍可查询、纠错或排队，原调用未知时保留目录保护，不静默新建会话重试。

## DeepSeek 环境

DeepSeek 的[官方 Claude Code 配置](https://api-docs.deepseek.com/quick_start/agent_integrations/claude_code)使用 Anthropic 兼容地址与 `ANTHROPIC_AUTH_TOKEN`，token 值就是 DeepSeek API Key，无需额外 Anthropic 订阅凭据。当前[1017 发布说明](https://api-docs.deepseek.com/news/news261017/)对应官方 `deepseek-flash` 别名；`[1m]` 是 Claude Code 的上下文窗口标记，不是另一个权重版本。服务商后续可以更新别名，不能将别名误认为本地锁定的模型权重。

```sh
export ANTHROPIC_BASE_URL=https://api.deepseek.com/anthropic
export ANTHROPIC_MODEL='deepseek-flash[1m]'
export ANTHROPIC_DEFAULT_OPUS_MODEL='deepseek-flash[1m]'
export ANTHROPIC_DEFAULT_SONNET_MODEL='deepseek-flash[1m]'
export ANTHROPIC_DEFAULT_HAIKU_MODEL=deepseek-flash
export CLAUDE_CODE_SUBAGENT_MODEL=deepseek-flash
export CLAUDE_CODE_EFFORT_LEVEL=max
export CLAUDE_CODE_AUTO_COMPACT_WINDOW=786432
```

适配器的默认主模型与 effort 来自环境；显式节点配置可覆盖默认值。管理端的模型更改只影响下一轮。模型列表明确标注为管理员配置的允许清单，不冒充服务商授权目录。服务进程不会自动读取 shell 文件：worker-example 使用专用启动脚本加载 `.zhenv`，linux-node 容器使用私有环境文件。改变服务默认模型后，确认该 Claude worker 空闲再更新其环境并重启它；修改 `.zhenv` 本身不会中断已开始的任务。直接使用终端 Claude 时重新加载环境即可。

自动压缩窗口按节点 Provider 的 `auto_compact_window`、进程环境变量
`CLAUDE_CODE_AUTO_COMPACT_WINDOW`、默认值 `786432` 的顺序选取，并显式注入每个
原生 worker。只接受 100000–1000000 的整数 token 数，配置错误在执行前拒绝。
此前 HB 的隔离环境漏传了已有 shell 设置，原生进程实际未使用这个窗口；仅修改
`.zhenv` 无法补救。两个锁定运行时均支持该变量，原生自动压缩会在窗口内预留输出
和压缩空间，不等到服务商 1M 上限才处理。依据：[官方自动压缩配置](https://code.claude.com/docs/en/model-config#set-the-auto-compact-window)。
自动压缩窗口配置与聊天 `/compact` 是不同入口。现已接入[独立手动压缩任务](SESSION_COMPACTION.md)，
用于已超限旧会话的恢复；保留原生会话及完整历史文件，不通过重跑失败任务验证压缩。

原生返回的实际模型与 token 单独记录；初始化时的配置名不冒充实际模型。SDK 自带的美元费用估算和 `firstParty` 标签不适用于 DeepSeek，HB 不将它们当成账单或余额发布。上游没有提供的剩余额度明确显示不可用。

## 故障与新 agent 接手

任务/attempt/完整请求指纹先持久化，再提交原生输入；不确定的提交不自动再次执行。原生结束结果先写入 0600 的独立证据文件、fsync 并原子替换，再向 Go 发送结果。IPC 丢响应后，新 agent 的 `reconcile` 只读原任务证据，不启动 CLI，不调用模型或工具。准备阶段的持久意图可证明没有提交新输入；已提交而缺少结束证据的任务维持 unknown，不能据此释放目录锁或 reset。

宿主工具使用任务、attempt 与原生 MCP 请求 ID 记录意图和结果。同一 ID 的重复请求读取原结果；未知副作用不重复调用，需用工具本身的查询/恢复入口核对。控制和工具读取分开调度，停止不排在耗时工具后面；返回前等待宿主工具结束，避免它们在工作区解锁后继续写入。原生会话、凭据和额度语义不与 Codex 或 DSH 互换。

## 部署示例

- worker-example：`~/service/harness-bridge/claude/`，独立用户服务 `harness-bridge-claude.service`，节点 `worker-example-claude`，提供者 `claude-code-worker-example`。
- linux-node：`~/service/harness-bridge/app/` 下新增 `claude-linux-node` 容器，节点 `linux-node-claude`，提供者 `claude-code-linux-node`；独立状态卷保存原生历史和调用证据。终端 CLI 和 Node.js 放在 `~/service/harness-bridge/claude/bin/`，官方 CLI 代码放在同目录树的 `runtime/cli/`。
- 同一物理工作目录沿用原工作区资源标识，使不同 worker 仍受中心目录锁保护。目标选择增加 `claude-worker-example` / `claude-linux-node`，用户可用别名 `cc` 选择 Claude Code、`cx` 选择 Codex；完整 target ID 仍兼容。默认目标与既有会话保持。
- 本机服务与容器均使用普通用户。新增节点凭据保留在中心静态配置，托管机器人不能签发节点凭据；中心只重载一次授权配置，已有 Codex、DSH 执行进程不重启，链路重连补传原状态。Hub 仍可选；直连节点使用相同适配器和恢复约定。

可先用 `/agent` 查看当前工程可切换的 Agent，使用 `/agent cc` 选择 Claude Code、`/agent cx` 选择 Codex；`cu`/`agy` 分别对应 Cursor Agent/Google Antigravity（需配置对应目标）。工程绑定后只能切换到同一工作副本的 Agent，节点由工程绑定唯一确定；worker-example Codex 和 worker-example Claude 的独立 worker 通过同一工作区资源标识和路径识别。`claude-linux-node` 当前仅开放 linux-node 的 assistant 工作区；worker-example 的工程目录沿用既有白名单，不提供 worker-example 与 linux-node 之间的工程迁移。首次尚未绑定工程时可先选目标再绑定目录。不同执行目标保留独立原生会话，切回 Codex 不会覆盖其原会话，也不会将 Codex 历史冒充 Claude 历史。

## 验证范围

隔离测试运行锁定的真实 CLI/SDK，只替换模型 HTTP 传输，覆盖宿主工具、原生会话继续、停止及结束证据；Go 故障测试覆盖丢响应、重启、新管理调用方、完整来源/路径/attempt 拒绝、磁盘写入失败、未知副作用不重放和慢工具停止。真实连通性探针使用独立空目录和原生状态，只请求固定短文本，不向飞书发送验收消息，不重跑已有业务任务。
