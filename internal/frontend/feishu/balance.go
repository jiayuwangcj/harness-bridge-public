package feishu

import (
	"encoding/json"
	"strings"
	"time"

	p "github.com/jiayuwangcj/harness-bridge-public/pkg/protocol"
)

// The presence of a balance is a capability, independent of harness/provider
// names. Missing balances leave the existing subscription-window UI intact.
func balanceText(raw json.RawMessage, detailed bool, now time.Time) string {
	if len(raw) == 0 || string(raw) == "null" {
		return ""
	}
	var b p.AccountBalance
	if json.Unmarshal(raw, &b) != nil || b.Validate() != nil {
		return "账户余额：暂不可用"
	}
	if b.Status != "available" {
		return "账户余额：暂不可用"
	}
	var parts []string
	for _, v := range b.Balances {
		part := v.Currency + " " + v.Total
		if detailed {
			part += "（赠送 " + v.Granted + "，充值 " + v.ToppedUp + "）"
		}
		parts = append(parts, part)
	}
	separator := " · "
	if detailed {
		separator = "\n"
	}
	text := "账户余额（" + b.Provider + "，" + b.CheckedAt.In(now.Location()).Format("01-02 15:04 MST") + "）：" + separator + strings.Join(parts, separator)
	if !*b.IsAvailable {
		text += separator + "上游标记余额不足，当前不可调用"
	}
	return text
}
