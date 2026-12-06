# Codex 适配约定

NativeVersion 是验证基准，不是拒绝新 CLI 的门槛；启动探测 app-server 协议。
绑定 cwd、sandbox 与审批语义来自主机配置，原生线程/turn 身份不混用。
原生动态工具只在 thread/start 声明；工具刷新使用完整旧原文创建 HB 自有线程，
不要求额度耗尽的旧模型总结。旧线程本体不改写，历史工具调用作为引用观察，不重新执行。
线程命名/元数据失败不导致模型或历史注入重放。完成事件可能没有 item，thread/read
作为结果与恢复证据。发生模型重路由但没有实际强度证据时清空 Effort。

## 流式正文

只在同一 thread/turn 的 item/started 明确声明 agentMessage/commentary 后，处理该 item
的 agentMessage/delta。未知阶段、final_answer、推理、工具和其他 turn 不作为预览。
未在开始时声明阶段的模型评论仍采用原有 item/completed 证据，入口将其合并到预览。
完成时用原生完整 item.Text 校正同一块，不更改最终 turn 结果；单独的最终总结和用量
继续原投递路径。共享 textstream 按秒合并、有界快照，不逐 token 写持久事件或发消息。

已绑定的原生事件刷新节点活性，执行时限独立判断。原生回归测试通过 Go 子进程
连接隔离的 app-server 替身，账户、会话和工作区使用临时数据。
