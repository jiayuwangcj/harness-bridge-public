package feishu

import (
	"context"
	"database/sql"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/jiayuwangcj/harness-bridge-public/pkg/modelcatalog"
	p "github.com/jiayuwangcj/harness-bridge-public/pkg/protocol"
)

const modelCatalogCacheTTL = time.Hour

type modelOffer struct {
	Selection p.ModelSelection `json:"selection"`
	Exact     bool             `json:"exact"`
}
type modelIntent struct {
	Fingerprint string     `json:"fingerprint"`
	Offer       modelOffer `json:"offer"`
}

func modelToken(value any) string {
	raw, _ := json.Marshal(value)
	return base64.RawURLEncoding.EncodeToString(raw)
}
func decodeModelToken(value string, out any) error {
	if len(value) > 2048 {
		return p.ErrInvalid
	}
	raw, err := base64.RawURLEncoding.DecodeString(value)
	if err != nil || json.Unmarshal(raw, out) != nil {
		return p.ErrInvalid
	}
	return nil
}
func (f *Frontend) openModelChoices(ctx context.Context) error {
	_, err := f.db.ExecContext(ctx, `CREATE TABLE IF NOT EXISTS hb_feishu_model_intents(id TEXT PRIMARY KEY,data TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS hb_feishu_model_catalogs(target TEXT PRIMARY KEY,data TEXT NOT NULL,updated BIGINT NOT NULL);`)
	return err
}
func (f *Frontend) modelCatalog(ctx context.Context, id string, in Inbound) (modelcatalog.Catalog, error) {
	return f.loadModelCatalog(ctx, id, in, false)
}
func (f *Frontend) loadModelCatalog(ctx context.Context, id string, in Inbound, refresh bool) (modelcatalog.Catalog, error) {
	targetKey := p.Fingerprint(in.Request.Target)
	if !refresh {
		var raw string
		var updated int64
		err := f.db.QueryRowContext(ctx, "SELECT data,updated FROM hb_feishu_model_catalogs WHERE target=?", targetKey).Scan(&raw, &updated)
		if err == nil && time.Now().UnixMilli()-updated < modelCatalogCacheTTL.Milliseconds() {
			var cached modelcatalog.Catalog
			if json.Unmarshal([]byte(raw), &cached) == nil && cached.Models != nil && cached.Validate() == nil {
				return cached, nil
			}
		}
	}
	raw, err := f.agentOperation(ctx, id, in, "models", map[string]any{})
	var c modelcatalog.Catalog
	if err != nil {
		return c, err
	}
	if json.Unmarshal(raw, &c) != nil || c.Models == nil {
		return c, p.ErrUnavailable
	}
	if err := c.Validate(); err != nil {
		return c, err
	}
	if encoded, err := json.Marshal(c); err == nil {
		_, _ = f.db.ExecContext(ctx, "INSERT INTO hb_feishu_model_catalogs(target,data,updated) VALUES(?,?,?) ON CONFLICT(target) DO UPDATE SET data=excluded.data,updated=excluded.updated", targetKey, string(encoded), time.Now().UnixMilli())
	}
	return c, nil
}
func (f *Frontend) invalidateModelCatalog(ctx context.Context, target p.Target) error {
	_, err := f.db.ExecContext(ctx, "DELETE FROM hb_feishu_model_catalogs WHERE target=?", p.Fingerprint(target))
	return err
}
func modelDirectoryLabel(c modelcatalog.Catalog) string {
	if c.Source == "operator_configured_allowlist" {
		return "管理员允许的模型（不代表上游额度或实际采用的强度）："
	}
	return "当前节点模型目录（不代表账户可用额度）："
}
func effortOrder(effort string) int {
	switch strings.ToLower(effort) {
	case "low":
		return 0
	case "medium", "mid":
		return 1
	case "high":
		return 2
	case "xhigh":
		return 3
	case "max":
		return 4
	case "ultra":
		return 5
	default:
		return 99
	}
}

func commonSeparatorPrefix(items []string) string {
	if len(items) < 2 {
		return ""
	}
	prefix := items[0]
	for _, item := range items[1:] {
		for !strings.HasPrefix(item, prefix) {
			if prefix == "" {
				return ""
			}
			runes := []rune(prefix)
			prefix = string(runes[:len(runes)-1])
		}
	}
	lastSep := strings.LastIndexAny(prefix, "-_/ ")
	if lastSep < 0 {
		return ""
	}
	prefix = prefix[:lastSep+1]
	for _, item := range items {
		if len(item) <= len(prefix) || strings.TrimSpace(item[len(prefix):]) == "" {
			return ""
		}
	}
	return prefix
}

func sharedPeerPrefix(index int, items []string) string {
	target := items[index]
	best := ""
	for j, other := range items {
		if j == index {
			continue
		}
		p := commonSeparatorPrefix([]string{target, other})
		if len(p) > len(best) {
			best = p
		}
	}
	if len([]rune(best)) < 4 {
		return ""
	}
	return best
}

func abbreviatePrefix(prefix string) string {
	tokens := strings.FieldsFunc(prefix, func(r rune) bool {
		return r == '-' || r == '_' || r == '.' || r == '/' || r == ' '
	})
	if len(tokens) == 0 {
		return prefix
	}
	var b strings.Builder
	for _, tok := range tokens {
		runes := []rune(tok)
		if len(runes) <= 2 || (runes[0] >= '0' && runes[0] <= '9') {
			b.WriteString(tok)
		} else {
			b.WriteRune(runes[0])
		}
	}
	b.WriteByte('-')
	return b.String()
}

func compactRunes(value string, limit int) string {
	runes := []rune(value)
	if len(runes) <= limit {
		return value
	}
	if limit <= 4 {
		return string(runes[:limit])
	}
	tail := min(5, limit/2-1)
	head := limit - 1 - tail
	return string(runes[:head]) + "…" + string(runes[len(runes)-tail:])
}

func modelButtonLabels(rawNames []string) []string {
	global := commonSeparatorPrefix(rawNames)
	trimmed := make([]string, len(rawNames))
	for i, name := range rawNames {
		trimmed[i] = strings.TrimPrefix(name, global)
	}
	out := make([]string, len(rawNames))
	for i, body := range trimmed {
		prefix := fmt.Sprintf("%d·", i+1)
		maxBody := 14 - len([]rune(prefix))
		if len([]rune(body)) > maxBody {
			if peer := sharedPeerPrefix(i, trimmed); peer != "" {
				candidate := abbreviatePrefix(peer) + strings.TrimPrefix(body, peer)
				if len([]rune(candidate)) < len([]rune(body)) {
					body = candidate
				}
			}
		}
		out[i] = prefix + compactRunes(body, maxBody)
	}
	return out
}

type modelMenuItem struct {
	ButtonKey string
	Line      string
	Command   string
}

func buildModelMenu(c modelcatalog.Catalog, items []modelcatalog.Entry, effort string) ([]modelMenuItem, bool) {
	selectable := c.Version == modelcatalog.Version && c.Selectable
	if effort != "" {
		var out []modelMenuItem
		for _, m := range items {
			if !selectable {
				continue
			}
			requested, selected, err := c.Resolve(p.ModelSelection{Model: m.Model, Effort: effort}, true)
			if err != nil {
				continue
			}
			line := m.Model
			if m.Name != "" && m.Name != m.Model {
				line += " · " + m.Name
			}
			if selected != requested {
				line += "（将使用 " + selected.Model + "）"
			}
			out = append(out, modelMenuItem{
				ButtonKey: m.Model,
				Line:      line,
				Command:   "/model @" + modelToken(modelOffer{Selection: requested, Exact: true}),
			})
		}
		return out, selectable
	}
	if !selectable {
		out := make([]modelMenuItem, 0, len(items))
		for _, m := range items {
			line := m.Model
			if m.Name != "" && m.Name != m.Model {
				line += " · " + m.Name
			}
			out = append(out, modelMenuItem{ButtonKey: m.Model, Line: line})
		}
		return out, false
	}
	familyVariants := map[string][]modelcatalog.Entry{}
	for _, m := range items {
		if m.EffortFamily != "" {
			familyVariants[m.EffortFamily] = append(familyVariants[m.EffortFamily], m)
		}
	}
	seenFamily := map[string]bool{}
	out := make([]modelMenuItem, 0, len(items))
	for _, m := range items {
		if m.EffortFamily != "" && len(familyVariants[m.EffortFamily]) >= 2 {
			if seenFamily[m.EffortFamily] {
				continue
			}
			seenFamily[m.EffortFamily] = true
			variants := append([]modelcatalog.Entry(nil), familyVariants[m.EffortFamily]...)
			sort.SliceStable(variants, func(i, j int) bool {
				return effortOrder(variants[i].DefaultEffort) < effortOrder(variants[j].DefaultEffort)
			})
			efforts := make([]string, 0, len(variants))
			for _, v := range variants {
				efforts = append(efforts, v.DefaultEffort)
			}
			out = append(out, modelMenuItem{
				ButtonKey: m.EffortFamily,
				Line:      m.EffortFamily + "（可选强度：" + strings.Join(efforts, " / ") + "）",
				Command:   "/models family " + modelToken(m.EffortFamily),
			})
			continue
		}
		line := m.Model
		if m.Name != "" && m.Name != m.Model {
			line += " · " + m.Name
		}
		var command string
		switch len(m.Efforts) {
		case 0:
			command = "/model @" + modelToken(modelOffer{Selection: p.ModelSelection{Model: m.Model}, Exact: true})
		case 1:
			command = "/model @" + modelToken(modelOffer{Selection: p.ModelSelection{Model: m.Model, Effort: m.Efforts[0].Effort}, Exact: true})
		default:
			command = "/models select " + modelToken(m.Model)
		}
		out = append(out, modelMenuItem{
			ButtonKey: m.Model,
			Line:      line,
			Command:   command,
		})
	}
	return out, true
}

func (f *Frontend) modelPage(ctx context.Context, id string, in Inbound, c modelcatalog.Catalog, items []modelcatalog.Entry, page int, query, hint, effort string) error {
	const size = 6
	if page < 0 || page > 1000 {
		return f.reject(ctx, id, in, "页码无效。")
	}
	if len(c.Models) == 0 {
		return f.finishChoicesAs(ctx, id, in, "当前 Agent 暂无可切换的模型，设置未更改。", sourceWarning, noticeAction{Label: "刷新目录", Command: "/models refresh"}, noticeAction{Label: "当前模型", Command: "/model"})
	}
	menu, selectable := buildModelMenu(c, items, effort)
	if len(menu) == 0 {
		msg := "没有匹配的模型，设置未更改。"
		if effort != "" {
			msg = "没有支持所选思考强度的模型，设置未更改。"
		}
		if hint != "" {
			msg = hint + "\n" + msg
		}
		return f.finishChoicesAs(ctx, id, in, msg, sourceWarning, noticeAction{Label: "查看全部模型", Command: "/models"}, noticeAction{Label: "当前模型", Command: "/model"})
	}
	if page*size >= len(menu) {
		page = 0
	}
	text := modelDirectoryLabel(c)
	if hint != "" {
		text = hint + "\n" + text
	}
	pageItems := menu[page*size : min((page+1)*size, len(menu))]
	buttonKeys := make([]string, len(pageItems))
	for i, item := range pageItems {
		text += fmt.Sprintf("\n%d. %s", i+1, item.Line)
		buttonKeys[i] = item.ButtonKey
	}
	labels := modelButtonLabels(buttonKeys)
	var actions []noticeAction
	if selectable {
		for i, item := range pageItems {
			actions = append(actions, noticeAction{Label: labels[i], Command: item.Command})
		}
	}
	text += fmt.Sprintf("\n第 %d/%d 页", page+1, (len(menu)+size-1)/size)
	if effort == "" {
		if page > 0 {
			actions = append(actions, noticeAction{Label: "上一页", Command: fmt.Sprintf("/models page %d %s", page-1, modelToken(query))})
		}
		if (page+1)*size < len(menu) {
			actions = append(actions, noticeAction{Label: "下一页", Command: fmt.Sprintf("/models page %d %s", page+1, modelToken(query))})
		}
		if query != "" {
			actions = append(actions, noticeAction{Label: "查看全部模型", Command: "/models"})
		}
		actions = append(actions, noticeAction{Label: "刷新目录", Command: "/models refresh"})
	} else if len(menu) > size {
		actions = append(actions, noticeAction{Label: "查看全部模型", Command: "/models"})
	}
	actions = append(actions, noticeAction{Label: "当前模型", Command: "/model"})
	return f.finishChoices(ctx, id, in, text, actions...)
}
func (f *Frontend) modelsControl(ctx context.Context, id string, in Inbound, args []string) error {
	refresh := len(args) == 1 && args[0] == "refresh"
	c, err := f.loadModelCatalog(ctx, id, in, refresh)
	if err != nil {
		return f.modelReadError(ctx, id, in, err)
	}
	if refresh {
		return f.modelPage(ctx, id, in, c, c.Models, 0, "", "", "")
	}
	page, query := 0, strings.Join(args, " ")
	if len(args) == 3 && args[0] == "page" {
		page, err = strconv.Atoi(args[1])
		if err != nil || decodeModelToken(args[2], &query) != nil {
			return f.reject(ctx, id, in, "页码无效。")
		}
	}
	if len(args) == 2 && args[0] == "family" {
		var family string
		if decodeModelToken(args[1], &family) != nil {
			return f.reject(ctx, id, in, "选择无效，请重新查看模型。")
		}
		if c.Version != modelcatalog.Version || !c.Selectable {
			return f.finishChoicesAs(ctx, id, in, "模型目录已变化，请重新选择。", sourceWarning, noticeAction{Label: "选择模型", Command: "/models"})
		}
		var variants []modelcatalog.Entry
		for _, entry := range c.Models {
			if strings.EqualFold(entry.EffortFamily, family) {
				variants = append(variants, entry)
			}
		}
		if len(variants) == 0 {
			return f.finishChoicesAs(ctx, id, in, "模型目录已变化，请重新选择。", sourceWarning, noticeAction{Label: "刷新目录", Command: "/models refresh"}, noticeAction{Label: "选择模型", Command: "/models"})
		}
		sort.SliceStable(variants, func(i, j int) bool {
			return effortOrder(variants[i].DefaultEffort) < effortOrder(variants[j].DefaultEffort)
		})
		text := "选择思考强度，下一轮生效。\n" + family
		var actions []noticeAction
		for _, v := range variants {
			label := v.DefaultEffort
			if v.Default {
				label += "（默认）"
			}
			actions = append(actions, noticeAction{
				Label:   label,
				Command: "/model @" + modelToken(modelOffer{Selection: p.ModelSelection{Model: v.Model, Effort: v.DefaultEffort}, Exact: true}),
			})
		}
		actions = append(actions, noticeAction{Label: "其他模型", Command: "/models"})
		return f.finishChoices(ctx, id, in, text, actions...)
	}
	if len(args) == 2 && args[0] == "select" {
		var name string
		if decodeModelToken(args[1], &name) != nil {
			return f.reject(ctx, id, in, "选择无效，请重新查看模型。")
		}
		matches := c.Match(name, true)
		if len(matches) != 1 || c.Version != modelcatalog.Version || !c.Selectable {
			return f.finishChoicesAs(ctx, id, in, "模型目录已变化，请重新选择。", sourceWarning, noticeAction{Label: "选择模型", Command: "/models"})
		}
		m := matches[0]
		text := "选择思考强度，下一轮生效。\n" + m.Model
		if m.EffortSource == "runtime_configuration" {
			text += "\n这里设置运行时强度，实际上游采用值以原生报告为准。"
		}
		var actions []noticeAction
		if len(m.Efforts) != 1 {
			actions = append(actions, noticeAction{Label: "自动", Command: "/model @" + modelToken(modelOffer{Selection: p.ModelSelection{Model: m.Model}, Exact: true})})
		}
		for _, effort := range m.Efforts {
			label := effort.Effort
			if effort.Effort == m.DefaultEffort {
				label += "（默认）"
			}
			actions = append(actions, noticeAction{Label: label, Command: "/model @" + modelToken(modelOffer{Selection: p.ModelSelection{Model: m.Model, Effort: effort.Effort}, Exact: true})})
		}
		actions = append(actions, noticeAction{Label: "其他模型", Command: "/models"})
		return f.finishChoices(ctx, id, in, text, actions...)
	}
	return f.modelPage(ctx, id, in, c, c.Search(query), page, query, "", "")
}
func (f *Frontend) modelReadError(ctx context.Context, id string, in Inbound, err error) error {
	if errors.Is(err, p.ErrForbidden) {
		return f.agentError(ctx, id, in, err)
	}
	text := "模型目录暂不可用，设置未更改。"
	if errors.Is(err, p.ErrUnsupported) {
		return f.rejectChoices(ctx, id, in, "当前 Agent 尚未开放模型选择。", noticeAction{Label: "查看状态", Command: "/status"}, noticeAction{Label: "选择 Agent", Command: "/target"})
	}
	if r, ok := ctx.Value(dialogueReceiptKey{}).(*dialogueReceipt); ok {
		r.Rejected = true
	}
	return f.finishChoicesAs(ctx, id, in, text, sourceWarning, noticeAction{Label: "重新读取目录", Command: "/models refresh"}, noticeAction{Label: "当前模型", Command: "/model"})
}
func (f *Frontend) modelControl(ctx context.Context, id string, in Inbound, args []string) error {
	if len(args) == 0 {
		raw, err := f.agentOperation(ctx, id, in, "model", map[string]any{})
		if err != nil {
			return f.agentError(ctx, id, in, err)
		}
		text, err := renderAgentResponse("model", raw)
		var status agentModelStatus
		if json.Unmarshal(raw, &status) != nil || status.selection().Model == "" {
			err = p.ErrUnavailable
		}
		if err != nil {
			return f.agentError(ctx, id, in, err)
		}
		return f.finishChoices(ctx, id, in, text, noticeAction{Label: "选择模型", Command: "/models"}, noticeAction{Label: "刷新", Command: "/model"})
	}
	fingerprint := p.Key(sessionScope(in.Request), in.Text)
	var intent modelIntent
	var raw string
	err := f.db.QueryRowContext(ctx, "SELECT data FROM hb_feishu_model_intents WHERE id=?", id).Scan(&raw)
	if err == nil {
		if json.Unmarshal([]byte(raw), &intent) != nil || intent.Fingerprint != fingerprint {
			return f.agentError(ctx, id, in, p.ErrForbidden)
		}
	} else if !errors.Is(err, sql.ErrNoRows) {
		return err
	} else {
		intent.Fingerprint = fingerprint
		if in.Notice != "" && len(args) == 1 && strings.HasPrefix(args[0], "@") {
			if decodeModelToken(strings.TrimPrefix(args[0], "@"), &intent.Offer) != nil || intent.Offer.Selection.Model == "" {
				return f.reject(ctx, id, in, "选择无效，请重新查看模型。")
			}
		} else {
			c, e := f.modelCatalog(ctx, id, in)
			if e != nil {
				return f.modelReadError(ctx, id, in, e)
			}
			if c.Version == modelcatalog.Version && !c.Selectable {
				return f.modelReadError(ctx, id, in, p.ErrUnsupported)
			}
			matches, effort := c.Parse(args)
			requested := p.ModelSelection{Model: strings.Join(args, " "), Effort: effort}
			if len(matches) == 1 {
				requested.Model = matches[0].Model
			} else if len(matches) == 0 && len(args) > 1 {
				requested.Model = strings.Join(args[:len(args)-1], " ")
				requested.Effort = args[len(args)-1]
			}
			resolved, _, e := c.Resolve(requested, true)
			if len(matches) > 1 || len(matches) == 0 && e != nil {
				hint := "简称对应多个模型，请选择；设置未更改。"
				if len(matches) == 0 {
					hint = "未找到这个模型，请选择；设置未更改。"
					if effort == "" && len(args) > 1 && effortOrder(args[len(args)-1]) < 99 {
						effort = args[len(args)-1]
						matches = c.Search(strings.Join(args[:len(args)-1], " "))
					} else {
						matches = c.Search(strings.Join(args, " "))
					}
					if len(matches) == 0 {
						matches = c.Models
					}
				}
				if r, ok := ctx.Value(dialogueReceiptKey{}).(*dialogueReceipt); ok {
					r.Rejected = true
				}
				return f.modelPage(ctx, id, in, c, matches, 0, "", hint, effort)
			}
			if e != nil {
				return f.rejectChoices(ctx, id, in, "该模型不支持这个思考强度，设置未更改。", noticeAction{Label: "选择强度", Command: "/models select " + modelToken(matches[0].Model)})
			}
			intent.Offer = modelOffer{Selection: resolved, Exact: c.Version == modelcatalog.Version}
		}
		data, _ := json.Marshal(intent)
		if _, err = f.db.ExecContext(ctx, "INSERT INTO hb_feishu_model_intents(id,data) VALUES(?,?) ON CONFLICT DO NOTHING", id, string(data)); err != nil {
			return err
		}
		if err = f.db.QueryRowContext(ctx, "SELECT data FROM hb_feishu_model_intents WHERE id=?", id).Scan(&raw); err != nil {
			return err
		}
		var frozen modelIntent
		if json.Unmarshal([]byte(raw), &frozen) != nil || p.Fingerprint(frozen) != p.Fingerprint(intent) {
			return f.agentError(ctx, id, in, p.ErrConflict)
		}
	}
	requested := intent.Offer.Selection
	params := map[string]any{"model": requested.Model, "effort": requested.Effort}
	if intent.Offer.Exact {
		params["exact"] = true
	}
	result, err := f.agentOperation(ctx, id, in, "model", params)
	var status struct {
		agentModelStatus
		AdjustedFrom *p.ModelSelection `json:"adjusted_from"`
	}
	if err == nil {
		if json.Unmarshal(result, &status) != nil || status.Next == nil || status.Next.Model == "" {
			err = p.ErrUnavailable
		} else if status.Next.Model != requested.Model || requested.Effort != "" && status.Next.Effort != requested.Effort {
			if status.AdjustedFrom == nil || *status.AdjustedFrom != requested || status.Next.Effort == "" {
				err = p.ErrUnavailable
			}
		} else if status.AdjustedFrom != nil {
			err = p.ErrUnavailable
		}
	}
	if err != nil {
		text := "设置结果待核对，请查看当前模型。"
		if errors.Is(err, p.ErrInvalid) || errors.Is(err, p.ErrUnsupported) {
			_ = f.invalidateModelCatalog(ctx, in.Request.Target)
			text = "该模型或强度已不可用，请重新选择。"
		}
		if errors.Is(err, p.ErrForbidden) {
			return f.agentError(ctx, id, in, err)
		}
		if r, ok := ctx.Value(dialogueReceiptKey{}).(*dialogueReceipt); ok {
			r.Rejected = true
		}
		return f.finishChoicesAs(ctx, id, in, text, sourceWarning, noticeAction{Label: "查看当前模型", Command: "/model"}, noticeAction{Label: "重新选择", Command: "/models"})
	}
	text, err := renderAgentResponse("model", result)
	if err != nil {
		return err
	}
	if status.AdjustedFrom != nil {
		text = "已选择同系列最接近的可用档位。\n" + text
	}
	return f.finishChoices(ctx, id, in, text+"\n下一轮生效。", noticeAction{Label: "选择模型", Command: "/models"}, noticeAction{Label: "查看状态", Command: "/status"})
}
