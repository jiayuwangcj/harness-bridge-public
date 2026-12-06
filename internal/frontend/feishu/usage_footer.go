package feishu

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"
	"unicode/utf8"

	"github.com/jiayuwangcj/harness-bridge-public/pkg/port"
	p "github.com/jiayuwangcj/harness-bridge-public/pkg/protocol"
)

const longReplyRunes = 800

// A result's optional accounting is frozen before sending any chunks. Neither a
// retry nor a fresh recovery caller re-queries a changing account or re-runs work.
func (f *Frontend) resultWithUsage(ctx context.Context, d p.Delivery, task p.Task, text string, source messageSource) (string, messageSource, error) {
	if source != sourceModel && source != sourceLegacy {
		return text, source, nil
	}
	lock, _ := f.sendLocks.LoadOrStore("result-presentation:"+d.ID, &sync.Mutex{})
	mu := lock.(*sync.Mutex)
	mu.Lock()
	defer mu.Unlock()
	fingerprint := p.Fingerprint(struct {
		Delivery p.Delivery
		Request  p.Request
	}{d, task.Request})
	var frozen, expected string
	var savedSource messageSource
	var ready, collect bool
	err := f.db.QueryRowContext(ctx, "SELECT fingerprint,text,source,ready FROM hb_feishu_result_messages WHERE id=?", d.ID).Scan(&expected, &frozen, &savedSource, &ready)
	if err == nil {
		if fingerprint != expected {
			return "", source, p.ErrConflict
		}
		if ready {
			return frozen, savedSource, nil
		}
		// A crash interrupted optional telemetry collection before any send. Use
		// the saved body and an explicit unavailable footer, without another call.
		text, source = frozen, savedSource
	} else if !errors.Is(err, sql.ErrNoRows) {
		return "", source, err
	} else {
		// Upgrades must preserve old bodies and chunk boundaries, including messages
		// first attempted by the preceding release without a footer.
		var attempted int
		if err = f.db.QueryRowContext(ctx, "SELECT count(*) FROM hb_feishu_sent WHERE id=?", p.Key("result:"+d.ID, "0")[:32]).Scan(&attempted); err != nil {
			return "", source, err
		}
		if attempted != 0 {
			return text, source, nil
		}
		if _, err = f.db.ExecContext(ctx, "INSERT INTO hb_feishu_result_messages(id,fingerprint,text,source,ready) VALUES(?,?,?,?,0)", d.ID, fingerprint, text, source); err != nil {
			return "", source, err
		}
		collect = true
	}
	quota := "剩余额度：查询未完成"
	agent := "当前Agent：状态查询未完成"
	if collect {
		// Both optional reads share one budget and the original task scope. They
		// read Agent state directly, never invoke a model or mutate its settings.
		queryCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
		defer cancel()
		agent = f.readAgentFooter(queryCtx, task, d.ID, d.Result)
		quota = f.readQuotaFooter(queryCtx, task, d.ID)
	}
	usage := json.RawMessage(nil)
	if d.Result != nil {
		usage = d.Result.Usage
	}
	if fence := updateFence(fenceState{}, text); fence.marker != "" {
		text += "\n" + fence.marker
	}
	footer := "HB 统计 · " + agent
	if utf8.RuneCountInString(text) >= longReplyRunes {
		footer += "\n" + tokenFooter(usage)
	}
	text += "\n\n---\n" + footer + "\n" + quota
	saved, err := f.db.ExecContext(ctx, "UPDATE hb_feishu_result_messages SET text=?,source=?,ready=1 WHERE id=? AND fingerprint=?", text, source, d.ID, fingerprint)
	if err != nil {
		return "", source, err
	}
	if n, err := saved.RowsAffected(); err != nil || n != 1 {
		return "", source, p.ErrConflict
	}
	return text, source, nil
}

func agentModelFooter(raw json.RawMessage, result *p.Result) string {
	var status agentModelStatus
	if json.Unmarshal(raw, &status) != nil || status.Next == nil {
		return "当前Agent：状态读取失败"
	}
	selected := status.selection()
	model, effort := strings.TrimSpace(selected.Model), status.effortLabel()
	if model == "" {
		model = "默认（未显式设置）"
	}
	text := "当前Agent：" + model + " · 思考强度：" + effort
	// Configuration can legitimately change before delivery. Do not pass it off
	// as the model that authored a reply already executed with different settings.
	if result != nil && result.Model != "" && (result.Model != selected.Model || result.Effort != "" && (result.Effort != selected.Effort || status.Source != "native_session")) {
		text += "\n本次实际模型：" + strings.Join(strings.Fields(result.Model), " ")
		if result.Effort != "" {
			text += " · 思考强度：" + strings.Join(strings.Fields(result.Effort), " ")
		} else {
			text += " · 思考强度：上游未报告"
		}
	} else if result != nil && result.Model != "" && result.Effort == "" {
		text += "\n本次思考强度：上游未报告"
	}
	return text
}

type agentModelStatus struct {
	Next      *p.ModelSelection `json:"next_model"`
	Effective *p.ModelSelection `json:"effective_model"`
	Source    string            `json:"effective_model_source"`
}

func (s agentModelStatus) selection() p.ModelSelection {
	if s.Effective != nil {
		return *s.Effective
	}
	if s.Next != nil {
		return *s.Next
	}
	return p.ModelSelection{}
}

func (s agentModelStatus) effortLabel() string {
	effort := strings.Join(strings.Fields(s.selection().Effort), " ")
	if effort == "" {
		return "上游未报告（未显式设置）"
	}
	switch s.Source {
	case "native_session":
		return effort
	case "model_default":
		return effort + "（模型默认）"
	default:
		return effort + "（配置值）"
	}
}

func (f *Frontend) readAgentFooter(ctx context.Context, task p.Task, deliveryID string, actual *p.Result) string {
	manager, ok := f.client.(port.AgentManager)
	if !ok {
		return "当前Agent：不支持状态查询"
	}
	r := task.Request
	op := p.AgentOperation{Version: p.AgentVersion, ID: p.Key("result-status", f.config.ID, deliveryID), Origin: r.Origin, Target: r.Target, Workspace: r.Workspace, WorkspacePath: r.WorkspacePath, Session: r.Session, Action: "status", Arguments: json.RawMessage(`{}`)}
	result, err := manager.Manage(ctx, op, "")
	if errors.Is(err, p.ErrUnsupported) {
		return "当前Agent：不支持状态查询"
	}
	if err != nil || result.Version != p.AgentVersion || len(result.Data) > p.MaxPayload {
		return "当前Agent：状态读取失败"
	}
	return agentModelFooter(result.Data, actual)
}

func (f *Frontend) readQuotaFooter(ctx context.Context, task p.Task, deliveryID string) string {
	manager, ok := f.client.(port.AgentManager)
	if !ok {
		return "剩余额度：上游未提供"
	}
	ctx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	r := task.Request
	op := p.AgentOperation{Version: p.AgentVersion, ID: p.Key("result-usage", f.config.ID, deliveryID), Origin: r.Origin, Target: r.Target, Workspace: r.Workspace, WorkspacePath: r.WorkspacePath, Session: r.Session, Action: "usage", Arguments: json.RawMessage(`{}`)}
	result, err := manager.Manage(ctx, op, "")
	if errors.Is(err, p.ErrUnsupported) {
		return "剩余额度：上游未提供"
	}
	if err != nil || result.Version != p.AgentVersion || len(result.Data) > p.MaxPayload {
		return "剩余额度：暂不可用"
	}
	return quotaFooter(result.Data, time.Now())
}

type tokenCounts struct {
	Total  *int64 `json:"totalTokens"`
	Input  *int64 `json:"inputTokens"`
	Cached *int64 `json:"cachedInputTokens"`
	Output *int64 `json:"outputTokens"`
}

func tokenFooter(raw json.RawMessage) string {
	var usage struct {
		tokenCounts
		Total *tokenCounts `json:"total"`
		Last  *tokenCounts `json:"last"`
	}
	if json.Unmarshal(raw, &usage) != nil {
		return "Token：上游未提供"
	}
	var parts []string
	if usage.Total != nil {
		if text := formatTokens(*usage.Total); text != "" {
			parts = append(parts, "会话累计 "+text)
		}
	}
	if usage.Last != nil {
		if text := formatTokens(*usage.Last); text != "" {
			parts = append(parts, "最近请求 "+text)
		}
	}
	if len(parts) == 0 {
		if text := formatTokens(usage.tokenCounts); text != "" {
			parts = append(parts, text)
		}
	}
	if len(parts) == 0 {
		return "Token：上游未提供"
	}
	return "Token：" + strings.Join(parts, "；")
}

func formatTokens(c tokenCounts) string {
	var fields []string
	if c.Input != nil && *c.Input >= 0 {
		fields = append(fields, "输入 "+tokenNumber(*c.Input))
	}
	if c.Output != nil && *c.Output >= 0 {
		fields = append(fields, "输出 "+tokenNumber(*c.Output))
	}
	if c.Cached != nil && *c.Cached >= 0 && c.Input != nil && *c.Cached <= *c.Input {
		fields = append(fields, "缓存命中 "+tokenNumber(*c.Cached)+"（含在输入中）")
	}
	if c.Total != nil && *c.Total >= 0 {
		fields = append([]string{"合计 " + tokenNumber(*c.Total)}, fields...)
	}
	return strings.Join(fields, " / ")
}

func tokenNumber(n int64) string {
	s := strconv.FormatInt(n, 10)
	for i := len(s) - 3; i > 0; i -= 3 {
		s = s[:i] + "," + s[i:]
	}
	return s
}

type quotaWindow struct {
	Used    *float64 `json:"usedPercent"`
	Minutes *int     `json:"windowDurationMins"`
	Reset   *int64   `json:"resetsAt"`
}

// quotaStatusText renders an explicitly observed provider quota fact. It never
// turns a successful request or a 429 into an invented live balance.
func quotaStatusText(raw json.RawMessage, now time.Time) string {
	var q struct {
		Provider   string `json:"provider"`
		State      string `json:"state"`
		ObservedAt int64  `json:"observed_at"`
		ResetAt    int64  `json:"reset_at"`
		Detail     string `json:"detail"`
	}
	if len(raw) == 0 || json.Unmarshal(raw, &q) != nil || q.State == "" && q.Detail == "" {
		return ""
	}
	name := "上游"
	if strings.Contains(strings.ToLower(q.Provider), "antigravity") {
		name = "Antigravity"
	} else if q.Provider != "" {
		name = q.Provider
	}
	switch q.State {
	case "exhausted":
		text := name + " 额度已用尽"
		if q.ResetAt > 0 {
			if q.ResetAt > now.Unix() {
				text += "，预计 " + time.Unix(q.ResetAt, 0).Format("2006-01-02 15:04") + " 重置"
			} else {
				text += "，上游提示的重置时间已过，可重试"
			}
		}
		return text + "；最近一次原生请求报告额度不足，实时余额/周配额上游未提供"
	case "ok":
		return name + " 最近一次请求成功；实时余额/周配额上游未提供"
	default:
		return name + " 额度状态：" + q.State
	}
}

type quotaBucket struct {
	Primary   *quotaWindow `json:"primary"`
	Secondary *quotaWindow `json:"secondary"`
}

func quotaFooter(raw json.RawMessage, now time.Time) string {
	var account struct {
		Balance json.RawMessage `json:"balance"`
		Quota   json.RawMessage `json:"quota"`
	}
	if json.Unmarshal(raw, &account) == nil {
		if text := balanceText(account.Balance, false, now); text != "" {
			return text
		}
		if text := quotaStatusText(account.Quota, now); text != "" {
			return "额度状态：" + text
		}
	}
	var response struct {
		Available bool `json:"rate_limits_available"`
		Native    struct {
			Limits  quotaBucket            `json:"rateLimits"`
			Buckets map[string]quotaBucket `json:"rateLimitsByLimitId"`
		} `json:"native"`
	}
	if json.Unmarshal(raw, &response) != nil {
		return "剩余额度：暂不可用"
	}
	if !response.Available {
		return "剩余额度：上游未提供"
	}
	var parts []string
	add := func(prefix string, b quotaBucket) {
		for i, w := range []*quotaWindow{b.Primary, b.Secondary} {
			if w == nil || w.Used == nil || *w.Used < 0 || math.IsNaN(*w.Used) || math.IsInf(*w.Used, 0) {
				continue
			}
			// A passed reset deadline describes an expired window, not current quota.
			if w.Reset != nil && (*w.Reset <= 0 || *w.Reset <= now.Unix()) {
				continue
			}
			label := []string{"主窗口", "次窗口"}[i]
			if w.Minutes != nil && *w.Minutes > 0 {
				switch {
				case *w.Minutes%1440 == 0:
					label = fmt.Sprintf("%d天", *w.Minutes/1440)
				case *w.Minutes%60 == 0:
					label = fmt.Sprintf("%d小时", *w.Minutes/60)
				default:
					label = fmt.Sprintf("%d分钟", *w.Minutes)
				}
			}
			part := fmt.Sprintf("%s%s %.1f%%", prefix, label, math.Max(0, 100-*w.Used))
			if w.Reset != nil {
				part += "（" + time.Unix(*w.Reset, 0).In(now.Location()).Format("01-02 15:04 MST") + " 重置）"
			}
			parts = append(parts, part)
		}
	}
	if len(response.Native.Buckets) > 0 {
		keys := make([]string, 0, len(response.Native.Buckets))
		for key := range response.Native.Buckets {
			keys = append(keys, key)
		}
		sort.Strings(keys)
		for _, key := range keys {
			if !p.ValidPeerID(key) || len(key) > 64 {
				continue
			}
			prefix := ""
			if len(keys) > 1 {
				prefix = key + " "
			}
			add(prefix, response.Native.Buckets[key])
		}
	} else {
		add("", response.Native.Limits)
	}
	if len(parts) == 0 {
		return "剩余额度：上游未提供有效窗口"
	}
	return "剩余额度（" + now.Format("01-02 15:04 MST") + "）：" + strings.Join(parts, " · ")
}
