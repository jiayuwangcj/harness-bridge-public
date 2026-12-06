# 群工程接口约定

不新增执行协议或平台名称分支。沿用 `hb.agent.v1`、完整 Origin 与工作区/会话协议；可选 Hub 和直连均通过既有 ACL 与节点授权。

`port.ManagedBot` 增加可选 `project_groups`、`conversations`。管理器仅为已经配对用户的完整群 Origin 注册精确权限，不签发任意群、用户或租户通配。可选 `ManagedConversationConnector.RunWithConversations` 接受 `ConversationRegistrar`，先持久注册再受理任务；相同群注册幂等，投影写入失败可由新接入调用修复。

群根会话为 `ConversationSession(botSession, fullRootOrigin)`；切换执行目标时先 `ChoiceSession`，话题再 `Key(base, thread)`，选择额外工作区最后 `WorkspaceSession`。三步顺序与 ACL 的 `AllowTopics` / `Workspaces` 派生一致；不得把私聊原生会话 ID 当作群会话。节点候选路径不等于实际绑定路径，只有显式群绑定才能提交任务。

群目录由群根维护，所有话题读取同一绑定；任务和控制继续使用各自完整话题 Origin。目录变更检查原群所有已知入队意图、真实任务和交接，读失败/未知活动不释放保护。消息入队和群绑定共用短时接收锁，停止/查询、平台群信息调用不占用该锁。

群信息由可选 `port.ConversationFields` 实现：

```go
ReadConversationField(context.Context, protocol.Origin, string) (protocol.ConversationField, error)
WriteConversationField(context.Context, protocol.Origin, protocol.ConversationChange, protocol.ConversationField) (protocol.ConversationField, error)
```

字段名为 `name`、`description`、`announcement`，参数仅表示当前群的目标值，不接受聊天提供的目标群 ID。`ConversationChange.ID` 是宿主生成的稳定意图 ID；公告读回 section reference/revision，修改只针对该段，初次创建使用相同 client_token。读和写分别留证，配置更新与结果投递分别记录。

未知写操作只能只读核对，不重复执行写入或调用工程模型；SDK 写请求禁止内部自动重放。入口私有 SQLite 保存 `writing/unknown/succeeded/rejected`、原值及目标值。`/group recover` 可被新的管理 agent 使用；平台当前值与期望一致只证明当前目标状态成立，不声称操作时间或从未发生过其他修改。

工程状态卡是群元信息的展示，不伪造飞书任意状态字段。卡片按已管理任务状态及独立节点状态读取聚合，更新同一 message；未确认第一次发送保留原消息及正文证明。人工确认消息引用的恢复必须验证同群、同应用机器人、未撤回卡片。其他应用、群或用户消息不能用作关联目标。

普通工程 Agent 直接通过 [conversation_group](conversation-groups.md) 使用群信息与创建能力，无需 `/` 前缀或额外管理意图模型。创建后先持久保存平台群 ID，再幂等注册精确权限及本地工程群；登记失败只恢复登记，不重放平台创建。未绑定窗口通过已有管理规划器引导建群和选目录，没有默认 cwd。快捷命令与原生工具共用写入日志和互斥保护。

`hb_feishu_group_setups` 独立保存初始化进度和实际 `ConversationAccess`：SDK 的 `bot_manager_id_list` 证明管理员，租户 scope 的 grant_status 证明全部消息权限，读取失败保持未知。注册群消息无需 mention；其他成员只通过 `hb_feishu_group_messages` 保存不可信背景，工程授权仍为原完整 Origin。平台没授予 `im:message.group_msg` 时不声称已能接收普通消息。

初始化沿用持久建群意图或平台群名称，与节点真实白名单进行唯一匹配；自动绑定只写一次本地绑定事务及稳定变更 ID，不创建模型任务，不覆盖现有目录。`group_input` 暂存初始化期间的自然输入，完成后更新实际工作路径再转交工程/引导队列；停止和其他群不等待该初始化。群状态卡可直接 `chat_id` 发送，UUID 与操作证据沿用既有机制，未知发送不自动新建第二张。既有创建意图可在升级时恢复名称及绑定，不重复建群。
