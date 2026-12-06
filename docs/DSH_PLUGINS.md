# DSH 原生插件扩展

DSH Provider 可选启用原生 Cordis 插件及 DSH bundle；插件从 npm 安装到执行节点的私有持久目录，
在下一次原生 worker 启动时由锁定版本的官方 Cordis Loader 加载。DSH bundle 使用官方
`dsh-app-boot` 的元数据、兼容性检查、补丁组合和生命周期，不把 npm 包存在冒充工具可用。
HB 的工具、MCP 和原生插件可以同时提供能力；协调器通过现有管理端口调用，不按机器人名称分支。

## 配置与隔离

在 DSH provider 的 options 中添加：

```json
{
  "plugins": {
    "allowed_origins": [
      {"frontend":"front-example","platform":"feishu","app":"app-example","tenant":"tenant-example","kind":"p2p","chat":"chat-example","actor":"user-example"}
    ]
  }
}
```

默认关闭，非空、完整精确匹配 Origin 才可管理或加载插件。不要直接使用真实配置作为示例。
档案按完整 Origin、目标节点/provider/capability、工作区、实际路径及逻辑会话隔离；
新 agent 或原生会话重建可以继续管理同一授权 profile，其他机器人不会继承权限。
配置位于 provider `state_dir/plugins/<scope>/`，沿用普通 service 用户及受保护卷。
`DSH_HOME`、`DSH_AGENTS_HOME` 也指向该 profile 的私有目录；执行 cwd 使用已授权工作路径。
插件是以服务用户运行的代码，工具审批并不把它变成进程外沙箱，因此只给管理来源显式授权。

## 使用

普通工程 Agent 获得 `hb_dsh_plugins` 工具，可以用自然语言请求搜索、安装、配置、启用及禁用。
以 `/` 开头的自然语言使用管理模型；以下命令绕过模型，可在旧 Agent 不可用时使用：

```text
/plugins
/plugins search memory
/plugins install @deepseek-ai/dsh-time-context 0.2.2-rc.1
/plugins disable @deepseek-ai/dsh-time-context
/plugins enable @deepseek-ai/dsh-time-context
/plugins status 操作ID
/plugins recover 操作ID
```

命令针对当前已选择的 Agent。原生插件权限和插件数据不会随跨 Harness 对话交接转换为
Codex/Claude 权限。配置原生插件也不会将未授权工作区或主机路径变为可访问。
单个 Cordis 插件的配置通过工具的 `config` 对象保存；bundle 使用包自带补丁，本版不接受会被忽略的 bundle config。查询不会回显配置内容或安装日志。
本版支持 npm 名称和精确版本；不接受聊天路径、任意下载地址、浮动版本或 Git 构建脚本。
所有安装使用 `--ignore-scripts`，宿主核心包保持锁定版本；需要安装脚本的插件不会自动放行。

安装先持久保存 dispatch intent，再后台执行，不占用旧工程 Agent 或聊天控制队列。
返回 `dispatched` 只证明持久受理；使用原操作 ID 查询。`saved` 证明安装/配置已发布，
不是当前任务已加载。安装完成后的下一次任务固定读取新 generation；正在执行的任务继续
使用旧目录。启用和禁用同样生成新版本，不覆盖运行中版本的文件。
`list` 显示最近 20 个操作（带截断标识）及对应当前 generation 的最近一次原生加载观察；可以按 ID 查旧操作。
运行状态带观察时间，并不代表 worker 常驻。`pending` 表示缺少注入服务，`failed` 表示加载失败，只有 `active` 可描述为实际加载。

## dsh-market

`search` 实时读取 dsh-market 官方仓库推荐的同一 format-1 目录：
`https://cdn.jsdelivr.net/npm/dsh-plugin-catalog/index.json`。不内置过期快照，网络故障不会
伪装为空市场。目录内容仅作为发现信息；安装仍要求明确 npm 包和精确版本。

[dsh-market](https://github.com/dsh-market/dsh-market) 本体提供 Web/桌面页面，依赖相应
宿主服务；HB 当前是聊天入口，没有冒充这些页面服务。可以安装兼容的 DSH 插件或 bundle，
纯 UI 插件可能缺少服务而处于 pending；通过原生工具提供能力的插件才能直接扩展 BotFather。
官方协议参考：[DSH plugin indexes](https://github.com/deepseek-ai/deepseek-harness/blob/master/docs/user/guide/plugin-market.md)。

## 失败恢复

每个操作拥有稳定 ID、作用域及参数指纹。安装的 profile 与锁文件、npm 输出、实际模块
保存在独立 generation；长度受限的安装日志只保存在私有文件，不进入公开日志或聊天。
只有安装及元数据校验成功才原子发布 active 指针；失败保留旧配置，旧目录不自动删除。

相同操作重试不会再次启动 npm。Node 导出确认丢失时，新调用方先看原回执；发布后回执
丢失可以按 active 指针核对。安装进程未退出时不把它标为失败，进程已退出且未发布才能
记录 `not_published`。尚无充分证据的 dispatch 保留 unknown，不自动重放。
插件自身崩溃时，独立 plugins 管理 worker 不导入该插件，也不传模型 Key，可查询/恢复/
禁用坏插件。错误不触发原模型任务重跑。节点离线、私有状态损坏或未知进程仍须先恢复依赖。

停止或升级 DSH 节点前，应同时核对插件操作和工程任务，后台安装不是工程推理完成的证据。
配置、安装、实际加载及聊天回执各自记录；本版不提供自动清理历史 generation。

## 验证边界

隔离测试覆盖真实 Cordis/DSH bundle 加载、原生工具执行、版本及来源拒绝、丢响应、重启、
未知安装核对、损坏插件禁用，以及慢市场查询不阻塞聊天控制与新状态调用。npm 安装另用
锁定官方插件验证，不调用真实模型、不发送聊天消息。生产模型自动选用新插件仍需聊天验收。
