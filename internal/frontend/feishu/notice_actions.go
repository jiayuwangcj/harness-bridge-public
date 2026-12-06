package feishu

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"strconv"
	"strings"
	"time"

	p "github.com/jiayuwangcj/harness-bridge-public/pkg/protocol"
	"github.com/larksuite/oapi-sdk-go/v3/event/dispatcher/callback"
)

// Notice actions are host-authored shortcuts to existing controls. The model
// cannot supply callback arguments, origins or paths. Drafts survive a planner
// restart; the final card, UUID and action scope freeze with its receipt.
type noticeAction struct {
	Label   string `json:"label"`
	Command string `json:"command"`
	Task    string `json:"task,omitempty"`
	Attempt string `json:"attempt,omitempty"`
	Handoff string `json:"handoff,omitempty"`
	Native  string `json:"native,omitempty"`
}
type noticeDraft struct {
	In      Inbound        `json:"in"`
	Actions []noticeAction `json:"actions"`
}
type noticeOption struct {
	In     Inbound      `json:"in"`
	Action noticeAction `json:"action"`
}

var noticeCommands = map[string]bool{"/model": true, "/models": true, "/help": true, "/target": true, "/node": true, "/workspace": true, "/workspaces": true, "/sessions": true, "/inherit": true, "/status": true, "/ps": true, "/usage": true, "/recover": true, "/handoff": true, "/artifacts": true, "/append": true, "/stop": true, "/cancel": true, "/resume": true, "/compact": true}

func (f *Frontend) openNoticeActions(ctx context.Context) error {
	_, err := f.db.ExecContext(ctx, `CREATE TABLE IF NOT EXISTS hb_feishu_notice_drafts(id TEXT PRIMARY KEY,parent TEXT NOT NULL,data TEXT NOT NULL);
CREATE INDEX IF NOT EXISTS hb_feishu_notice_parent ON hb_feishu_notice_drafts(parent);
CREATE TABLE IF NOT EXISTS hb_feishu_notices(id TEXT PRIMARY KEY,data TEXT NOT NULL,card TEXT NOT NULL,message TEXT NOT NULL DEFAULT '',first_attempt BIGINT NOT NULL DEFAULT 0,expires BIGINT NOT NULL);`)
	return err
}

func (f *Frontend) queueNotice(ctx context.Context, tx *sql.Tx, id string, in Inbound, text string, source messageSource, actions ...noticeAction) error {
	draft, _ := json.Marshal(noticeDraft{In: in, Actions: actions})
	if _, err := tx.ExecContext(ctx, "INSERT INTO hb_feishu_notice_drafts(id,parent,data) VALUES(?,?,?) ON CONFLICT DO NOTHING", id, id, string(draft)); err != nil {
		return err
	}
	request, _ := json.Marshal(in.Request)
	if _, err := tx.ExecContext(ctx, "INSERT INTO hb_feishu_receipts(id,message,thread,text,request,source) VALUES(?,?,?,?,?,?) ON CONFLICT DO NOTHING", id, in.Message, in.Request.Origin.Thread != "", text, string(request), source); err != nil {
		return err
	}
	return f.freezeNotice(ctx, tx, id, id, in, replyMessage{Text: text, Source: source})
}

func (f *Frontend) unboundNotice(ctx context.Context, id string, in Inbound) error {
	return f.finishChoices(ctx, id, in, "请先选择工作目录。", noticeAction{Label: "选择目录", Command: "/workspaces"}, noticeAction{Label: "选择 Agent", Command: "/target"})
}
func (f *Frontend) finishChoices(ctx context.Context, id string, in Inbound, text string, actions ...noticeAction) error {
	return f.finishChoicesAs(ctx, id, in, text, sourceSystem, actions...)
}
func (f *Frontend) rejectChoices(ctx context.Context, id string, in Inbound, text string, actions ...noticeAction) error {
	if result, ok := ctx.Value(dialogueReceiptKey{}).(*dialogueReceipt); ok {
		result.Rejected = true
	}
	return f.finishChoicesAs(ctx, id, in, text, sourceWarning, actions...)
}
func (f *Frontend) finishChoicesAs(ctx context.Context, id string, in Inbound, text string, source messageSource, actions ...noticeAction) error {
	if len(actions) > 40 {
		return p.ErrInvalid
	}
	for _, action := range actions {
		fields := strings.Fields(action.Command)
		if action.Label == "" || len(fields) == 0 || !noticeCommands[fields[0]] {
			return p.ErrInvalid
		}
	}
	parent := id
	if result, ok := ctx.Value(dialogueReceiptKey{}).(*dialogueReceipt); ok && result.Parent != "" {
		parent = result.Parent
	}
	raw, _ := json.Marshal(noticeDraft{In: in, Actions: actions})
	if _, err := f.db.ExecContext(ctx, "INSERT INTO hb_feishu_notice_drafts(id,parent,data) VALUES(?,?,?) ON CONFLICT DO NOTHING", id, parent, string(raw)); err != nil {
		return err
	}
	return f.finishAs(ctx, id, in, text, source)
}

func (f *Frontend) freezeNotice(ctx context.Context, tx *sql.Tx, id, parent string, in Inbound, reply replyMessage) error {
	if !f.config.CardActions || f.selectionSender == nil || (reply.Source != sourceSystem && reply.Source != sourceWarning && reply.Source != sourceError) {
		return nil
	}
	var attempted bool
	if err := tx.QueryRowContext(ctx, "SELECT EXISTS(SELECT 1 FROM hb_feishu_sent WHERE id IN (?,?))", p.Key("receipt:"+id, "0")[:32], p.Key(id, "0")[:32]).Scan(&attempted); err != nil {
		return err
	}
	if attempted {
		return nil
	} // An old uncertain plain receipt keeps its exact payload.
	rows, err := tx.QueryContext(ctx, "SELECT data FROM hb_feishu_notice_drafts WHERE parent=? ORDER BY rowid", parent)
	if err != nil {
		return err
	}
	var options []noticeOption
	seen := map[string]bool{}
	for rows.Next() {
		var raw string
		var draft noticeDraft
		if err = rows.Scan(&raw); err != nil {
			break
		}
		if json.Unmarshal([]byte(raw), &draft) != nil {
			err = p.ErrInvalid
			break
		}
		if sessionScope(draft.In.Request) != sessionScope(in.Request) {
			continue
		}
		for _, a := range draft.Actions {
			key := p.Fingerprint(a)
			if !seen[key] && len(options) < 40 {
				options = append(options, noticeOption{In: draft.In, Action: a})
				seen[key] = true
			}
		}
	}
	if err == nil {
		err = rows.Err()
	}
	rows.Close()
	if err != nil {
		return err
	}
	if len(options) == 0 {
		return nil
	}
	var card map[string]any
	if json.Unmarshal([]byte(renderCard(reply.Text, 2)), &card) != nil {
		return p.ErrInvalid
	}
	var buttons []any
	for i, option := range options {
		buttons = append(buttons, map[string]any{"tag": "button", "type": "default", "text": map[string]string{"tag": "plain_text", "content": option.Action.Label}, "value": map[string]string{"hb_action": "notice_control", "notice": id, "choice": strconv.Itoa(i)}})
		if len(buttons) == 3 || i == len(options)-1 {
			card["elements"] = append(card["elements"].([]any), compactActions(buttons))
			buttons = nil
		}
	}
	applyPanel(card, reply.Source, "")
	content, _ := json.Marshal(card)
	if len(content) > 28<<10 {
		return p.ErrInvalid
	}
	raw, _ := json.Marshal(options)
	_, err = tx.ExecContext(ctx, "INSERT INTO hb_feishu_notices(id,data,card,expires) VALUES(?,?,?,?) ON CONFLICT DO NOTHING", id, string(raw), string(content), time.Now().Add(6*time.Hour).Unix())
	return err
}

func (f *Frontend) sendNotice(ctx context.Context, id, to string, thread bool) (bool, error) {
	var raw, message string
	var first int64
	err := f.db.QueryRowContext(ctx, "SELECT card,message,first_attempt FROM hb_feishu_notices WHERE id=?", id).Scan(&raw, &message, &first)
	if errors.Is(err, sql.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return true, err
	}
	if message != "" {
		return true, nil
	}
	if f.selectionSender == nil {
		return true, p.ErrUnsupported
	}
	now := time.Now().UnixMilli()
	if first != 0 && now-first > int64(55*time.Minute/time.Millisecond) {
		return true, p.ErrConflict
	}
	if first == 0 {
		if _, err = f.db.ExecContext(ctx, "UPDATE hb_feishu_notices SET first_attempt=? WHERE id=? AND first_attempt=0", now, id); err != nil {
			return true, err
		}
	}
	message, err = f.selectionSender(ctx, to, "", p.Key("notice-card", id)[:32], thread, raw)
	if err != nil {
		return true, err
	}
	if message == "" {
		return true, p.ErrUnavailable
	}
	_, err = f.db.ExecContext(ctx, "UPDATE hb_feishu_notices SET message=? WHERE id=? AND message=''", message, id)
	return true, err
}

func (f *Frontend) noticeOption(ctx context.Context, id string, index int) (noticeOption, error) {
	var data string
	var expires int64
	if err := f.db.QueryRowContext(ctx, "SELECT data,expires FROM hb_feishu_notices WHERE id=?", id).Scan(&data, &expires); err != nil {
		return noticeOption{}, err
	}
	var options []noticeOption
	if json.Unmarshal([]byte(data), &options) != nil || index < 0 || index >= len(options) || time.Now().Unix() > expires {
		return noticeOption{}, p.ErrForbidden
	}
	option := options[index]
	if !f.authorized(option.In.Request) || !f.dialogueScopeCurrent(option.In) {
		return noticeOption{}, p.ErrForbidden
	}
	if option.Action.Handoff != "" {
		var latest string
		if err := f.db.QueryRowContext(ctx, "SELECT id FROM hb_feishu_handoffs WHERE origin=? ORDER BY rowid DESC LIMIT 1", p.Fingerprint(option.In.Request.Origin)).Scan(&latest); err != nil || latest != option.Action.Handoff {
			return noticeOption{}, p.ErrForbidden
		}
	}
	return option, nil
}
func (f *Frontend) acceptNoticeCard(ctx context.Context, event *callback.CardActionTriggerEvent) (*callback.CardActionTriggerResponse, error) {
	toast := func(s string) (*callback.CardActionTriggerResponse, error) {
		return &callback.CardActionTriggerResponse{Toast: &callback.Toast{Type: "info", Content: s}}, nil
	}
	id, _ := event.Event.Action.Value["notice"].(string)
	choice, _ := event.Event.Action.Value["choice"].(string)
	index, err := strconv.Atoi(choice)
	if err != nil {
		return toast("按钮已失效。")
	}
	option, err := f.noticeOption(ctx, id, index)
	if err != nil {
		return toast("卡片已过期或工程已切换，请重新查看。")
	}
	var message string
	if err = f.db.QueryRowContext(ctx, "SELECT message FROM hb_feishu_notices WHERE id=?", id).Scan(&message); err != nil {
		return nil, err
	}
	o := option.In.Request.Origin
	operator := event.Event.Operator
	c := event.Event.Context
	if !f.config.CardActions || message == "" || message != c.OpenMessageID || o.Chat != c.OpenChatID || o.Actor != operator.OpenID || o.Tenant != value(operator.TenantKey) || o.Tenant != event.EventV2Base.Header.TenantKey {
		return toast("当前用户或窗口无权操作。")
	}
	in := option.In
	in.Notice = id
	in.NoticeChoice = index
	in.Command = strings.Fields(option.Action.Command)[0]
	in.Text = option.Action.Command
	in.Management = false
	in.Planned = false
	in.Silent = false
	in.Task = ""
	in.Argument = ""
	in.Resources = nil
	in.History = nil
	fields := strings.Fields(in.Text)
	if len(fields) > 1 {
		in.Task = fields[1]
	}
	if len(fields) > 2 {
		in.Argument = strings.Join(fields[2:], " ")
	}
	// One mutation per offered action, even when Feishu supplies a new event ID.
	// Read-only refresh buttons may be used repeatedly with distinct events.
	key := p.Key("notice-control", id, choice)
	if len(fields) == 1 && (in.Command == "/model" || in.Command == "/models" || in.Command == "/status" || in.Command == "/ps" || in.Command == "/usage" || in.Command == "/recover" || in.Command == "/help" || in.Command == "/target" || in.Command == "/workspaces" || in.Command == "/node" || in.Command == "/sessions" || in.Command == "/handoff") {
		key = p.Key(key, event.EventV2Base.Header.EventID)
	}
	if in.Command == "/models" && len(fields) > 1 {
		key = p.Key(key, event.EventV2Base.Header.EventID)
	}
	raw, _ := json.Marshal(in)
	kind := "control"
	if in.Command == "/model" || in.Command == "/models" {
		kind = "model_control"
	}
	if _, err = f.db.ExecContext(ctx, "INSERT INTO hb_feishu_ingress(id,kind,data) VALUES(?,?,?) ON CONFLICT DO NOTHING", key, kind, string(raw)); err != nil {
		return nil, err
	}
	return toast("已收到。")
}

func (f *Frontend) validateNoticeControl(ctx context.Context, in Inbound) error {
	option, err := f.noticeOption(ctx, in.Notice, in.NoticeChoice)
	if err != nil {
		return err
	}
	if option.Action.Command != in.Text || p.Fingerprint(option.In.Request) != p.Fingerprint(in.Request) {
		return p.ErrForbidden
	}
	if option.Action.Task != "" {
		task, err := f.client.Get(ctx, option.Action.Task)
		if err != nil {
			return err
		}
		if task.Attempt != option.Action.Attempt || sessionScope(task.Request) != sessionScope(in.Request) {
			return p.ErrForbidden
		}
	}
	if option.Action.Native != "" {
		raw, err := f.agentOperation(ctx, p.Key(in.Notice, "native-guard"), option.In, "status", map[string]any{})
		if err != nil {
			return err
		}
		var status struct {
			Session string `json:"native_session"`
		}
		if json.Unmarshal(raw, &status) != nil || status.Session != option.Action.Native {
			return p.ErrForbidden
		}
	}
	return nil
}
