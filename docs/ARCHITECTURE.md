# ADR-0001：独立桥接核心与 DSH 原生适配

状态：原生包 POC 已通过，开发实现中；完整宿主和真实联调待确认。日期：2026-11-07。

## 目标

从零实现飞书 + DSH。平台与 Harness 的行为差异在适配层处理，未来增加 Claude Code 或 Codex 时沿用桥接核心，不把平台 API 写入会话调度逻辑。

## 逻辑组件

集群框架采用 Go，已经实现的接口、模块和协议见 [GO_FRAMEWORK.md](GO_FRAMEWORK.md)。Go 协调核心、节点执行器、传输与存储依赖 `pkg/port` 和 `pkg/protocol`，通过注册组合多入口、多节点、多提供者。后续飞书入口及 DSH 原生 worker 已接入 Go，DSH 最小真实推理通过，见 [FEISHU_DSH.md](FEISHU_DSH.md)；下图描述原 TypeScript POC 的适配边界。真实飞书和完整工具生命周期仍待验收。

```text
ChatAdapters（当前仅有飞书开发实现）
  ├─ FeishuAdapter
  ├─ DiscordAdapter（新增设计，未实现）
  ├─ 长连接消息、卡片回调、资源下载
  └─ 文本/卡片/文件投递与平台重试
          │ 标准消息、控制请求、结果投递
BridgeCore
  ├─ 身份、作用域、工作区绑定
  ├─ 任务调度与独立控制通道
  ├─ 问题等待与回执
  ├─ 状态/模型/用量投影
  └─ 事务存储与投递 outbox
          │ HarnessPort + capabilities
DshNativeAdapter
  ├─ Agent followup / steer / cancel / whenIdle
  ├─ Session 恢复、目录和模型目录/选择
  └─ 原生事件、问题、权限策略与持久状态
```

首个运行形态可由 DSH profile 加载本工程原生插件，再由插件启动桥接核心和飞书适配器。这是宿主方式，不要求 BridgeCore 依赖 DSH 类型。后续增加其他 Harness 时可提供不同宿主和入口。

`0.1.0-dev.1` 同时提供独立开发宿主，直接组合锁定的 Cordis/AgentLoop/Session/JSONL/LLM 原生包，便于先验证文本和持久控制链路。它尚不挂载文件、Shell 或权限问答插件。原生插件入口已编译，但 DSH CLI profile 加载及编程工具配置仍是未完成验收项；不能把独立内核测试替代完整 CLI 生命周期验证。

## 核心约束

1. 窗口键包含 platform/app/tenant/chat/topic；用户身份同样分平台和应用，不能按显示名匹配。
2. 多窗口绑定同一 DSH session 时共用调度键。权限在 bridge 入站和 Harness 调用前分别校验，不能把会话 ID 当作授权证明。
3. 推理队列与控制通道分开；STOP、取消、steer、问题回答须立即可处理。
4. 运行阶段和结果投递分别建模。重发结果不重新调用模型或工具。
5. 独立直连保留 SQLite，仅可选 Hub 使用中心 PostgreSQL。Go 已实现模式组合和基础任务/资源/投递事务，原 TypeScript POC 仍保存其绑定与模型设置；两者状态未迁移。真实 Harness 自己拥有原生日志，不直接修改日志来切换会话。完整验收边界见 [Go 框架](GO_FRAMEWORK.md)、[ADR-0004](CONTROL_PLANE.md) 与 [ADR-0005](DEPLOYMENT_MODES.md)。
6. 模型设置保存为下一轮期望值；任务记录和卡片固定实际启动模型。忙碌时不触发原生 next-step 切换。
7. 绑定添加和工作区配置可热加载，不依赖全局空闲；对已绑定窗口保持目录不可变。能力尚未加载时明确提示未入队。
8. 问题回答使用带 request/session/user/window 绑定的短期句柄，检查过期和任务状态；不伪造空答案，晚到的按钮不能作用于新任务。
9. 持久会话恢复不等于重新运行上次任务。断线后核对输入收据、真实执行状态和已保存的结果，再决定继续等候、补发或提示人工核对。
10. 凭据从受限实例配置注入，日志以字段白名单输出，不持久化 Token/Secret 或原始授权错误体。

## 多实例扩展要求

Hub 为可选集群组件。无集群需求的用户可将聊天入口直连指定执行节点，无需 Hub、中心数据库或集群网络。独立模式保留本地会话、控制和投递能力，仅协调本节点管理的任务；多聊天入口本身不要求启用 Hub。启用 Hub 后才提供节点发现、跨节点计算/Agent 调用、全局资源与任务管理。两种模式复用标准执行契约和 Harness 适配器，资源所有权切换须显式排空/核对，Hub 故障不自动降级直连。见 [ADR-0005](DEPLOYMENT_MODES.md)。

用户指定机器人或 Agent，通过常在线 Hub 调用其他节点的计算及大模型/Agent 能力。目标为 linux-node 的飞书 + DSH 和 worker-example 笔记本的 Codex 双向协作。默认 linux-node 兼任 Hub，worker-example 的轻量 Connector 经专用逻辑网络主动建立长连接，换网或休眠后重连对账；Hub 也可独立部署到常在线服务器。方案见 [ADR-0002](MULTI_INSTANCE.md)：Go 协议框架已实现，真实异构调用与漫游仍待验收。

Hub 通过中心 PostgreSQL 管理节点、能力、工程/工作副本、绑定、任务、资源认领、控制和 outbox；执行节点保存自己的收据、原生会话和产物，不直接访问中心数据库或共享 SQLite 文件/认证状态。资源分配与真实测量分别记录，远端失联不自动释放未知活动的写占用。指定节点的任务经稳定请求 ID、独立控制和持久结果协议协调；心跳失联不触发任务重跑。计算任务与跨 Harness Agent 子任务均须双向验收。网络层建议 Tailscale，应用层仍需认证、授权及断线恢复；各节点模型访问路由保持独立。首期无负载均衡、多中心选主或运行活动跨机接管。

## 多聊天入口扩展要求

用户需要同时使用 Discord 和飞书，入口与节点/Harness 的选择彼此独立。默认各窗口上下文隔离，资源允许时并行；显式共享原生会话才共享 FIFO 和模型设置。共享资源由相应协调器管理，结果按来源投递。见 [ADR-0003](MULTI_FRONTEND.md)：Go 已实现通用多入口协议和飞书模块，真实飞书/Discord 并行及跨平台身份管理仍待验收；原 TypeScript Transport 仍为单飞书入口。

## 能力模型

HarnessPort 暴露经过验证的 capabilities：session discovery/resume、cancel、steer、models、usage、questions、images、compact、fork 等。只有真实可用能力才启用 UI。首版必要能力缺失应阻止发布，而非用 disabled 按钮掩盖功能缺失。

业务用量、余额和平台 API 限流分别建模，注明 provider/account 范围。已有 Codex 协议的方法名、权限字符串、额度桶及状态文件都不是 DSH 契约。

## 运行和发布

原工程实例保留为独立对比对象。新工程使用自己的状态目录、DSH home、飞书应用和 systemd 单元。仅代码升级可能需要当前实例 drain；配置和绑定新增不能依赖重启。

升级采用版本固定、预验证、健康检查和可回滚版本目录。须检查桥接、飞书连接、DSH 宿主、模型目录和配置加载状态；不能因一层连通就报告整体上线。
