// Classify locally; upstream messages can contain prompts, paths and secrets.
// Only these stable codes and fixed public descriptions cross the worker pipe.
export function nativeFailure(message: string): { code: string; text: string } {
 if (/maximum context length|prompt (?:is )?too long|context[_ -](?:window|length|limit|exceeded)|context.{0,40}(?:exceed|too (?:long|large))|input.{0,20}(?:exceeds|too long)/i.test(message))
  return { code: 'provider_context_limit', text: '请求超出模型上下文上限。请先压缩上下文，或选择新的会话并保留原历史。' };
 if (/insufficient[_ -](?:balance|quota|credit)|billing_error|credit balance|payment required|余额不足/i.test(message))
  return { code: 'provider_balance_insufficient', text: '模型账户余额或可用额度不足。请检查余额及账户配置后恢复。' };
 if (/authentication_failed|invalid[_ -](?:api[_ -])?key|unauthorized|authentication error/i.test(message))
  return { code: 'provider_authentication_failed', text: '模型认证失败。请检查执行节点的凭据配置。' };
 if (/model_not_found|model.{0,30}(?:does not exist|not found|not supported)/i.test(message))
  return { code: 'provider_model_unavailable', text: '模型不存在或当前账户无法访问。请重新选择可用模型。' };
 if (/rate_limit|rate limit|too many requests/i.test(message))
  return { code: 'provider_rate_limited', text: '模型服务限流。请等待限流解除后检查原任务状态。' };
 return { code: 'provider_native_error', text: '模型或原生 Agent 执行失败。请检查原任务记录；不会自动重跑工程任务。' };
}
