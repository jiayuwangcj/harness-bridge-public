# 协议约定

协议与传输无关，provider、capability 和 frontend 名称仅用作不透明路由键，不驱动协调分支。
资源 ID 是同一物理副本的规范身份，不是主机路径；incarnation 是持久 journal 身份。
Budget 合并提供者与调用方资源最低要求；Kind 仅描述算力或 agent 类别，不决定派发。
控制收据状态区分 queued、submitted、rejected、unknown。

Result.OutputSource 由适配器根据原生事件设定，不猜测文本来源；空值代表旧版未指定。
Effort 必须来自实际执行证据，不能根据后来设置补填。Outcome 的终态是已证明的结果；
传输/提供者失败导致的 unknown 仍保留资源，不能自动重跑。

Result.preview 是适配器已核验的可见助手正文累计快照，不包含隐藏推理、工具参数或日志。
它只允许 model/running，遵循有界 UTF-8 文本约定；旧客户端可忽略该可选字段。
预览不代表完成，不写入最终 Output，不改变最终结果、附件、额度尾注或送达确认。
