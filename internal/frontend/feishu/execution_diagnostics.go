package feishu

const legacySilenceDiagnostic = "provider_no_progress"
const receiptSuppressed = 2

var executionDiagnostics = map[string]string{
	"provider_protocol_error":                   "原生 Agent 返回的通信格式或协议版本不正确。请核对节点与 worker 版本；原任务保护保留，勿重复提交。",
	"provider_watchdog_timeout":                 "执行超过节点时限，已请求取消，尚未确认原生任务结束。工作区保护仍保留，请核对状态，勿重复提交。",
	"provider_timeout":                          "原生 Agent 调用超时，无法证明任务结束。工作区保护仍保留，请先核对原任务。",
	"provider_stream_closed":                    "原生 Agent 的响应流意外关闭。无法确认工具是否已执行，请核对原任务，勿重复提交。",
	"provider_panicked_requires_reconciliation": "执行适配器发生异常。已保留工作区保护，请核对原任务与节点日志。",
	"provider_execution_uncertain":              "执行连接异常，任务结果尚未确认。已保留工作区保护，请核对原任务。",
	"provider_cancel_unconfirmed":               "取消尚未得到原生结束证据。已保留工作区保护，请先核对状态。",
	"provider_context_limit":                    "模型报告上下文超限。请等待原任务结束后压缩上下文，或核对状态；原历史保留。",
	"provider_authentication_failed":            "模型认证失败，请检查执行节点的凭据配置。",
	"provider_balance_insufficient":             "模型账户余额或额度不足，请检查账户后恢复。",
	"provider_rate_limited":                     "模型服务限流，正在等待原生 Agent 的处理结果。",
	"provider_model_unavailable":                "模型不存在或当前账户无法访问，请检查模型配置。",
	"provider_native_error":                     "原生 Agent 报错。请核对原任务状态和执行节点日志，勿重复提交。",
	"invalid_provider_outcome":                  "Agent 返回了无效执行状态，已保留保护，请核对原生记录。",
	"invalid_provider_result":                   "Agent 返回了无效结果，已保留保护，请核对原生记录。",
}
