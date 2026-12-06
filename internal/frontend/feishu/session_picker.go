package feishu

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	p "github.com/jiayuwangcj/harness-bridge-public/pkg/protocol"
	"github.com/larksuite/oapi-sdk-go/v3/event/dispatcher/callback"
	im "github.com/larksuite/oapi-sdk-go/v3/service/im/v1"
)

type SelectionSender func(context.Context, string, string, string, bool, string) (string, error)

func selectionSender(send sdkReply, patch sdkPatch) SelectionSender {
	return func(ctx context.Context, anchor, message, uuid string, thread bool, content string) (string, error) {
		ctx = context.WithValue(ctx, peerSendKey{}, new(atomic.Int32))
		if message != "" {
			r, e := patch(ctx, im.NewPatchMessageReqBuilder().MessageId(message).Body(im.NewPatchMessageReqBodyBuilder().Content(content).Build()).Build())
			if e != nil || r == nil || !r.Success() {
				return "", p.ErrUnavailable
			}
			return message, nil
		}
		r, e := send(ctx, im.NewReplyMessageReqBuilder().MessageId(anchor).Body(im.NewReplyMessageReqBodyBuilder().MsgType("interactive").Content(content).Uuid(uuid).ReplyInThread(thread).Build()).Build())
		if e != nil || r == nil || !r.Success() || r.Data == nil || value(r.Data.MessageId) == "" {
			return "", p.ErrUnavailable
		}
		return value(r.Data.MessageId), nil
	}
}

type sessionPrompt struct {
	In     Inbound              `json:"in"`
	Items  []p.SessionCandidate `json:"items"`
	Cursor string               `json:"cursor,omitempty"`
	Page   int                  `json:"page"`
	Result string               `json:"result,omitempty"`
}

func sessionScope(r p.Request) string {
	return p.Key(p.Fingerprint(r.Origin), p.Fingerprint(r.Target), r.Session, r.Workspace, r.WorkspacePath)
}
func (f *Frontend) openSessionPicker(ctx context.Context) error {
	_, e := f.db.ExecContext(ctx, `CREATE TABLE IF NOT EXISTS hb_feishu_session_decisions(scope TEXT PRIMARY KEY,prompt TEXT NOT NULL,state TEXT NOT NULL);
 CREATE TABLE IF NOT EXISTS hb_feishu_session_prompts(id TEXT PRIMARY KEY,scope TEXT NOT NULL,data TEXT NOT NULL,message TEXT NOT NULL DEFAULT '',selected TEXT NOT NULL DEFAULT '',state TEXT NOT NULL DEFAULT 'waiting',expires INTEGER NOT NULL,dirty INTEGER NOT NULL DEFAULT 1,first_attempt INTEGER NOT NULL DEFAULT 0,initial_card TEXT NOT NULL);
 CREATE TABLE IF NOT EXISTS hb_feishu_session_clicks(id TEXT PRIMARY KEY);`)
	return e
}
func (f *Frontend) sessionCandidates(ctx context.Context, id string, in Inbound, cursor string) (p.SessionCandidates, error) {
	raw, e := f.agentOperation(ctx, id, in, "session_candidates", map[string]string{"cursor": cursor})
	var v p.SessionCandidates
	if e == nil && (json.Unmarshal(raw, &v) != nil || len(v.Items) > 100 || len(v.Cursor) > 4096) {
		e = p.ErrUnavailable
	}
	for _, item := range v.Items {
		if item.Choice == "" || len(item.Choice) > 256 || len(item.Title) > 1000 || len(item.Preview) > 4000 {
			e = p.ErrUnavailable
		}
	}
	return v, e
}

// Returns waiting=true until the user explicitly chooses. Discovery is metadata
// only; it neither starts a native session nor submits an engineering task.
func (f *Frontend) ensureSessionSelection(ctx context.Context, id string, in Inbound, force bool) (bool, error) {
	if !f.config.SessionPicker || in.Request.WorkspacePath == "" {
		return false, nil
	}
	if !force {
		if imported, e := f.hasHandoffBinding(ctx, in); e != nil || imported {
			return false, e
		}
	}
	lock, _ := f.sessionLocks.LoadOrStore(sessionScope(in.Request), new(sync.Mutex))
	lock.(*sync.Mutex).Lock()
	defer lock.(*sync.Mutex).Unlock()
	scope := sessionScope(in.Request)
	var previous, state string
	e := f.db.QueryRowContext(ctx, "SELECT prompt,state FROM hb_feishu_session_decisions WHERE scope=?", scope).Scan(&previous, &state)
	if e != nil && !errors.Is(e, sql.ErrNoRows) {
		return false, e
	}
	if state == "blocked" && !force {
		return true, nil
	}
	if state == "waiting" {
		var expires int64
		if e = f.db.QueryRowContext(ctx, "SELECT expires FROM hb_feishu_session_prompts WHERE id=?", previous).Scan(&expires); e != nil {
			return false, e
		}
		if time.Now().Unix() < expires {
			return true, nil
		}
	} else if state == "ready" && !force {
		return false, nil
	}
	candidates, e := f.sessionCandidates(ctx, id, in, "")
	if errors.Is(e, p.ErrUnsupported) {
		_, e = f.db.ExecContext(ctx, "INSERT INTO hb_feishu_session_decisions(scope,prompt,state) VALUES(?,'','ready') ON CONFLICT(scope) DO UPDATE SET state='ready'", scope)
		return false, e
	}
	if e != nil {
		return false, e
	}
	if !force && (candidates.Current || len(candidates.Items) == 0 && candidates.Cursor == "") {
		_, e = f.db.ExecContext(ctx, "INSERT INTO hb_feishu_session_decisions(scope,prompt,state) VALUES(?,'','ready') ON CONFLICT(scope) DO UPDATE SET state='ready'", scope)
		return false, e
	}
	prompt := sessionPrompt{In: in, Items: candidates.Items, Cursor: candidates.Cursor}
	raw, _ := json.Marshal(prompt)
	pid := p.ID()
	tx, e := f.db.BeginTx(ctx, nil)
	if e != nil {
		return false, e
	}
	defer tx.Rollback()
	if _, e = tx.ExecContext(ctx, "INSERT INTO hb_feishu_session_prompts(id,scope,data,expires,initial_card) VALUES(?,?,?,?,?)", pid, scope, string(raw), time.Now().Add(time.Hour).Unix(), renderSessionPicker(pid, prompt, "waiting", f.config.CardActions)); e != nil {
		return false, e
	}
	if _, e = tx.ExecContext(ctx, "INSERT INTO hb_feishu_session_decisions(scope,prompt,state) VALUES(?,?,'waiting') ON CONFLICT(scope) DO UPDATE SET prompt=excluded.prompt,state='waiting'", scope, pid); e != nil {
		return false, e
	}
	return true, tx.Commit()
}
func (f *Frontend) showSessionPicker(ctx context.Context, id string, in Inbound) error {
	if in.Request.WorkspacePath == "" {
		return f.reject(ctx, id, in, "请先选择工作目录，再查看该目录的历史会话。")
	}
	waiting, e := f.ensureSessionSelection(ctx, id, in, true)
	if e != nil {
		return f.agentError(ctx, id, in, e)
	}
	if !waiting {
		return f.finish(ctx, id, in, "当前节点未开放历史会话选择。")
	}
	if f.selectionSender != nil {
		if _, dialogue := ctx.Value(dialogueReceiptKey{}).(*dialogueReceipt); !dialogue {
			return f.discard(ctx, id)
		}
	}
	return f.finish(ctx, id, in, "请选择历史会话，或新建会话。")
}
func renderSessionPicker(id string, v sessionPrompt, state string, buttons bool) string {
	elements := []any{map[string]any{"tag": "div", "text": map[string]string{"tag": "plain_text", "content": "工作目录：" + v.In.Request.WorkspacePath + "\n选择历史会话，或新建会话。"}}}
	button := func(label, choice string) any {
		return map[string]any{"tag": "button", "text": map[string]string{"tag": "plain_text", "content": label}, "type": "default", "value": map[string]string{"hb_action": "session_choice", "prompt": id, "choice": choice}}
	}
	if state != "waiting" {
		text := v.Result
		if text == "" {
			text = "选择已记录，正在核对会话。"
		}
		elements = append(elements, map[string]any{"tag": "div", "text": map[string]string{"tag": "plain_text", "content": text}})
	} else {
		start := min(v.Page*5, len(v.Items))
		end := min(start+5, len(v.Items))
		for i := start; i < end; i++ {
			item := v.Items[i]
			stamp := "时间未提供"
			if item.UpdatedAt > 0 {
				stamp = time.Unix(item.UpdatedAt, 0).In(time.FixedZone("CST", 8*3600)).Format("2006-01-02 15:04:05")
			}
			text := fmt.Sprintf("%d. %s\n%s · %s", i+1, item.Title, stamp, item.Source)
			if item.Preview != "" && item.Preview != item.Title {
				text += "\n" + item.Preview
			}
			if item.Disabled {
				text += "\n此会话有活动，暂不可选择。"
			}
			row := map[string]any{"tag": "div", "text": map[string]string{"tag": "plain_text", "content": text}}
			if buttons && !item.Disabled {
				label := "继承"
				if item.Owned {
					label = "继续"
				}
				row["extra"] = button(label, strconv.Itoa(i+1))
			}
			elements = append(elements, row)
		}
		if buttons {
			actions := []any{button("新建会话", "new")}
			if v.Page > 0 {
				actions = append(actions, button("上一页", "prev"))
			}
			if end < len(v.Items) || v.Cursor != "" {
				actions = append(actions, button("下一页", "next"))
			}
			elements = append(elements, compactActions(actions))
		} else {
			elements = append(elements, map[string]any{"tag": "div", "text": map[string]string{"tag": "plain_text", "content": "按钮暂不可用，可用自然语言说明要继续哪个会话。"}})
		}
	}
	card := map[string]any{"config": map[string]bool{"wide_screen_mode": true, "update_multi": true}, "elements": elements}
	applyPanel(card, sourceSystem, "选择这个目录的会话")
	raw, _ := json.Marshal(card)
	return string(raw)
}
func (f *Frontend) SessionUIOnce(ctx context.Context) error {
	if f.selectionSender == nil {
		return nil
	}
	rows, e := f.db.QueryContext(ctx, "SELECT id,data,message,state,first_attempt,expires,initial_card FROM hb_feishu_session_prompts WHERE dirty=1 ORDER BY rowid LIMIT 32")
	if e != nil {
		return e
	}
	type item struct {
		id, raw, message, state, initial string
		first, expires                   int64
	}
	var all []item
	for rows.Next() {
		var v item
		if e = rows.Scan(&v.id, &v.raw, &v.message, &v.state, &v.first, &v.expires, &v.initial); e != nil {
			rows.Close()
			return e
		}
		all = append(all, v)
	}
	e = rows.Err()
	rows.Close()
	if e != nil {
		return e
	}
	var first error
	for _, v := range all {
		var prompt sessionPrompt
		if json.Unmarshal([]byte(v.raw), &prompt) != nil {
			return p.ErrInvalid
		}
		if !f.authorized(prompt.In.Request) {
			continue
		}
		now := time.Now().Unix()
		if v.message == "" && v.first > 0 && now-v.first > 55*60 {
			if first == nil {
				first = p.ErrConflict
			}
			continue
		}
		if v.first == 0 {
			if _, e = f.db.ExecContext(ctx, "UPDATE hb_feishu_session_prompts SET first_attempt=? WHERE id=?", now, v.id); e != nil {
				return e
			}
		}
		state := v.state
		if now > v.expires && state == "waiting" {
			state = "expired"
			prompt.Result = "卡片已过期，请重新查看该目录的会话。"
		}
		content := renderSessionPicker(v.id, prompt, state, f.config.CardActions)
		if v.message == "" {
			content = v.initial
		}
		message, err := f.selectionSender(ctx, prompt.In.Message, v.message, p.Key("session-picker", v.id)[:32], prompt.In.Request.Origin.Thread != "", content)
		if err != nil {
			if first == nil {
				first = err
			}
			continue
		}
		if _, e = f.db.ExecContext(ctx, "UPDATE hb_feishu_session_prompts SET message=? WHERE id=? AND message=''", message, v.id); e != nil {
			return e
		}
		if v.message == "" && (v.state != "waiting" || prompt.Page != 0 || state == "expired") {
			continue
		}
		// A concurrent click must not lose the update that reflects its result.
		if _, e = f.db.ExecContext(ctx, "UPDATE hb_feishu_session_prompts SET message=?,dirty=0 WHERE id=? AND data=? AND state=?", message, v.id, v.raw, v.state); e != nil && first == nil {
			first = e
		}
	}
	return first
}
func (f *Frontend) queueSessionChoice(ctx context.Context, pid, choice, eventID string) error {
	var raw, scope, state, selected string
	var expires int64
	if e := f.db.QueryRowContext(ctx, "SELECT data,scope,state,selected,expires FROM hb_feishu_session_prompts WHERE id=?", pid).Scan(&raw, &scope, &state, &selected, &expires); e != nil {
		return e
	}
	var prompt sessionPrompt
	if json.Unmarshal([]byte(raw), &prompt) != nil {
		return p.ErrInvalid
	}
	route := f.route(prompt.In.Request.Origin)
	if route == nil {
		return p.ErrForbidden
	}
	current := prompt.In
	applyWorkspaceRoute(&current, *route)
	if sessionScope(current.Request) != scope || !f.authorized(prompt.In.Request) || time.Now().Unix() > expires {
		return p.ErrForbidden
	}
	var active string
	if e := f.db.QueryRowContext(ctx, "SELECT prompt FROM hb_feishu_session_decisions WHERE scope=?", scope).Scan(&active); e != nil {
		return e
	}
	if active != pid {
		return p.ErrForbidden
	}
	if state != "waiting" || selected != "" {
		return p.ErrConflict
	}
	if choice != "new" && choice != "next" && choice != "prev" {
		n, e := strconv.Atoi(choice)
		if e != nil || n < 1 || n > len(prompt.Items) || prompt.Items[n-1].Disabled {
			return p.ErrInvalid
		}
	}
	in := prompt.In
	in.Command = "/inherit"
	in.Argument = choice
	in.Text = "/inherit " + choice
	in.Task = pid
	in.Silent = true
	encoded, _ := json.Marshal(in)
	id := p.Key("session-click", pid, eventID)
	tx, e := f.db.BeginTx(ctx, nil)
	if e != nil {
		return e
	}
	defer tx.Rollback()
	result, e := tx.ExecContext(ctx, "INSERT INTO hb_feishu_session_clicks(id) VALUES(?) ON CONFLICT DO NOTHING", id)
	if e != nil {
		return e
	}
	count, _ := result.RowsAffected()
	if count == 0 {
		return nil
	}
	result, e = tx.ExecContext(ctx, "UPDATE hb_feishu_session_prompts SET selected=?,state='selected',dirty=1 WHERE id=? AND state='waiting' AND selected=''", choice, pid)
	if e != nil {
		return e
	}
	count, _ = result.RowsAffected()
	if count != 1 {
		return p.ErrConflict
	}
	if _, e = tx.ExecContext(ctx, "INSERT INTO hb_feishu_ingress(id,kind,data) VALUES(?,'session_choice',?) ON CONFLICT DO NOTHING", id, string(encoded)); e != nil {
		return e
	}
	return tx.Commit()
}
func (f *Frontend) acceptSessionCard(ctx context.Context, event *callback.CardActionTriggerEvent) (*callback.CardActionTriggerResponse, error) {
	toast := func(text string) (*callback.CardActionTriggerResponse, error) {
		return &callback.CardActionTriggerResponse{Toast: &callback.Toast{Type: "info", Content: text}}, nil
	}
	pid, _ := event.Event.Action.Value["prompt"].(string)
	choice, _ := event.Event.Action.Value["choice"].(string)
	var raw, message string
	if e := f.db.QueryRowContext(ctx, "SELECT data,message FROM hb_feishu_session_prompts WHERE id=?", pid).Scan(&raw, &message); e != nil {
		return toast("选择卡片不存在或已失效。")
	}
	var prompt sessionPrompt
	if json.Unmarshal([]byte(raw), &prompt) != nil {
		return nil, p.ErrInvalid
	}
	op := event.Event.Operator
	c := event.Event.Context
	o := prompt.In.Request.Origin
	if !f.config.CardActions || message == "" || message != c.OpenMessageID || c.OpenChatID != o.Chat || op.OpenID != o.Actor || value(op.TenantKey) != o.Tenant || event.EventV2Base.Header.TenantKey != o.Tenant {
		return toast("当前用户或窗口未获选择权限。")
	}
	if e := f.queueSessionChoice(ctx, pid, choice, event.EventV2Base.Header.EventID); e != nil {
		return toast("卡片已处理、过期，或当前工作目录已经变化；请重新查看会话。")
	}
	return toast("选择已记录，核对结果将在卡片中更新。")
}
func (f *Frontend) chooseSessionText(ctx context.Context, id string, in Inbound, arg string) error {
	var pid string
	e := f.db.QueryRowContext(ctx, "SELECT prompt FROM hb_feishu_session_decisions WHERE scope=? AND state='waiting'", sessionScope(in.Request)).Scan(&pid)
	if errors.Is(e, sql.ErrNoRows) && strings.TrimSpace(arg) == "new" {
		return f.selectFreshSession(ctx, id, in)
	}
	if e != nil {
		return f.reject(ctx, id, in, "当前没有待选择的会话，请先查看这个目录的会话。")
	}
	if e = f.queueSessionChoice(ctx, pid, strings.TrimSpace(arg), id); e != nil {
		return f.agentError(ctx, id, in, e)
	}
	return f.finish(ctx, id, in, "选择已记录，核对结果将在会话卡片中更新。")
}

// Explicitly creating a conversation must work after a completed selection or
// failed import too. The host still checks admission and node activity first.
func (f *Frontend) selectFreshSession(ctx context.Context, id string, in Inbound) error {
	if in.Request.WorkspacePath == "" {
		return f.reject(ctx, id, in, "请先绑定工作目录，再新建会话。")
	}
	lock := f.admissionLock(in.Request.Origin)
	if !lock.TryLock() {
		return f.reject(ctx, id, in, "当前有请求正在入队，请先查询状态；新会话尚未切换。")
	}
	defer lock.Unlock()
	if busy, e := f.sessionBusy(ctx, id, in); e != nil {
		return f.agentError(ctx, id, in, e)
	} else if busy {
		return f.reject(ctx, id, in, "当前有未结束或待核对的任务，请先查询或停止；新会话尚未切换。")
	}
	if err := f.clearHandoffBinding(ctx, in); err != nil {
		return err
	}
	_, e := f.agentOperation(ctx, p.Key("fresh-session", id), in, "session_select", map[string]string{"choice": "new"})
	if errors.Is(e, p.ErrUnsupported) {
		_, e = f.agentOperation(ctx, p.Key("fresh-session-reset", id), in, "reset", map[string]any{})
	}
	if e != nil {
		return f.agentError(ctx, id, in, e)
	}
	if _, e := f.db.ExecContext(ctx, "INSERT INTO hb_feishu_session_decisions(scope,prompt,state) VALUES(?,'','ready') ON CONFLICT(scope) DO UPDATE SET prompt='',state='ready'", sessionScope(in.Request)); e != nil {
		return e
	}
	return f.finish(ctx, id, in, "已选择新会话，工作目录保留。")
}
func (f *Frontend) SessionChoiceOnce(ctx context.Context) error {
	id, in, _, e := f.pending(ctx, "session_choice")
	if e != nil || id == "" {
		return e
	}
	var raw, scope, choice, state string
	if e = f.db.QueryRowContext(ctx, "SELECT data,scope,selected,state FROM hb_feishu_session_prompts WHERE id=?", in.Task).Scan(&raw, &scope, &choice, &state); e != nil {
		return e
	}
	var prompt sessionPrompt
	if json.Unmarshal([]byte(raw), &prompt) != nil {
		return p.ErrInvalid
	}
	if state == "applying" || state == "unknown" {
		prompt.Result = "上次会话选择结果未确认，未重复执行；请查询当前状态后重新查看会话。"
		return f.finishSessionChoice(ctx, id, in.Task, scope, prompt, "unknown", false)
	}
	if state == "done" || state == "rejected" || state == "cancelled" {
		return f.discard(ctx, id)
	}
	route := f.route(in.Request.Origin)
	if route == nil {
		return f.discard(ctx, id)
	}
	current := in
	applyWorkspaceRoute(&current, *route)
	if !f.authorized(in.Request) || sessionScope(current.Request) != scope {
		prompt.Result = "工作目录已经变化，旧选择未执行。"
		return f.finishSessionChoice(ctx, id, in.Task, scope, prompt, "rejected", false)
	}
	if choice == "next" || choice == "prev" {
		if choice == "prev" {
			prompt.Page = max(0, prompt.Page-1)
		} else {
			if (prompt.Page+1)*5 >= len(prompt.Items) && prompt.Cursor != "" {
				next, err := f.sessionCandidates(ctx, p.Key(id, "page"), in, prompt.Cursor)
				if err != nil {
					return err
				}
				known := map[string]bool{}
				for _, item := range prompt.Items {
					if item.Key != "" {
						known[item.Key] = true
					}
				}
				for _, item := range next.Items {
					if item.Key != "" && known[item.Key] {
						continue
					}
					prompt.Items = append(prompt.Items, item)
					if item.Key != "" {
						known[item.Key] = true
					}
				}
				prompt.Cursor = next.Cursor
			}
			if (prompt.Page+1)*5 < len(prompt.Items) {
				prompt.Page++
			}
		}
		return f.finishSessionChoice(ctx, id, in.Task, scope, prompt, "waiting", false)
	}
	busy, err := f.sessionBusy(ctx, id, in)
	if err != nil {
		return err
	}
	if busy {
		prompt.Result = "当前目录仍有未结束或待核对的任务，选择未生效；先处理任务，再重新选择。"
		return f.finishSessionChoice(ctx, id, in.Task, scope, prompt, "rejected", false)
	}
	selected := "new"
	title := "新会话"
	if choice != "new" {
		n, err := strconv.Atoi(choice)
		if err != nil || n < 1 || n > len(prompt.Items) {
			return p.ErrInvalid
		}
		selected = prompt.Items[n-1].Choice
		title = prompt.Items[n-1].Title
	}
	if _, e = f.db.ExecContext(ctx, "UPDATE hb_feishu_session_prompts SET state='applying' WHERE id=?", in.Task); e != nil {
		return e
	}
	if err := f.clearHandoffBinding(ctx, in); err != nil {
		return err
	}
	_, err = f.agentOperation(ctx, p.Key("session-select", in.Task), in, "session_select", map[string]string{"choice": selected})
	if err != nil {
		prompt.Result = "会话选择未确认或被拒绝，工程任务仍在等待；请查询状态后重新查看会话。"
		return f.finishSessionChoice(ctx, id, in.Task, scope, prompt, "unknown", false)
	}
	prompt.Result = "已选择：" + title + "。后续任务继续使用此选择。"
	if choice == "new" {
		prompt.Result = "已选择新会话；收到工程任务后才创建 Codex 会话。"
	} else if !prompt.Items[mustIndex(choice)].Owned {
		prompt.Result += "\n外部对话记录将在下一轮开始前载入，原会话保持不变。"
	}
	return f.finishSessionChoice(ctx, id, in.Task, scope, prompt, "done", true)
}
func mustIndex(v string) int { n, _ := strconv.Atoi(v); return n - 1 }
func (f *Frontend) finishSessionChoice(ctx context.Context, id, pid, scope string, prompt sessionPrompt, state string, ready bool) error {
	raw, _ := json.Marshal(prompt)
	tx, e := f.db.BeginTx(ctx, nil)
	if e != nil {
		return e
	}
	defer tx.Rollback()
	if _, e = tx.ExecContext(ctx, "UPDATE hb_feishu_session_prompts SET data=?,state=?,selected='',dirty=1 WHERE id=?", string(raw), state, pid); e != nil {
		return e
	}
	if ready {
		if _, e = tx.ExecContext(ctx, "UPDATE hb_feishu_session_decisions SET state='ready' WHERE scope=? AND prompt=?", scope, pid); e != nil {
			return e
		}
	} else if state != "waiting" {
		if _, e = tx.ExecContext(ctx, "UPDATE hb_feishu_session_decisions SET state='blocked' WHERE scope=? AND prompt=?", scope, pid); e != nil {
			return e
		}
	}
	if _, e = tx.ExecContext(ctx, "UPDATE hb_feishu_ingress SET done=1 WHERE id=?", id); e != nil {
		return e
	}
	return tx.Commit()
}

func (f *Frontend) pendingSessionContext(in Inbound) any {
	if !f.config.SessionPicker {
		return nil
	}
	if r := f.route(in.Request.Origin); r != nil {
		applyWorkspaceRoute(&in, *r)
	}
	var raw string
	if f.db.QueryRow("SELECT p.data FROM hb_feishu_session_decisions d JOIN hb_feishu_session_prompts p ON p.id=d.prompt WHERE d.scope=? AND d.state='waiting'", sessionScope(in.Request)).Scan(&raw) != nil {
		return nil
	}
	var prompt sessionPrompt
	if json.Unmarshal([]byte(raw), &prompt) != nil {
		return nil
	}
	type item struct {
		Number   int    `json:"number"`
		Title    string `json:"title"`
		Disabled bool   `json:"disabled"`
	}
	var items []item
	for i, v := range prompt.Items {
		items = append(items, item{i + 1, v.Title, v.Disabled})
	}
	return map[string]any{"items": items, "new_allowed": true, "buttons": f.config.CardActions, "more": prompt.Cursor != ""}
}
func (f *Frontend) sessionWaiting(ctx context.Context, in Inbound) (bool, error) {
	if !f.config.SessionPicker {
		return false, nil
	}
	if r := f.route(in.Request.Origin); r != nil {
		applyWorkspaceRoute(&in, *r)
	}
	var state string
	var expires int64
	e := f.db.QueryRowContext(ctx, "SELECT d.state,p.expires FROM hb_feishu_session_decisions d JOIN hb_feishu_session_prompts p ON p.id=d.prompt WHERE d.scope=?", sessionScope(in.Request)).Scan(&state, &expires)
	if errors.Is(e, sql.ErrNoRows) {
		return false, nil
	}
	if e != nil {
		return false, e
	}
	return state == "blocked" || state == "waiting" && time.Now().Unix() < expires, nil
}

func (f *Frontend) cancelHeldSubmissions(ctx context.Context, in Inbound) (int, error) {
	waiting, e := f.sessionWaiting(ctx, in)
	if e != nil || !waiting {
		return 0, e
	}
	source := p.Key(in.Request.Origin.App, in.Request.Origin.Tenant, in.Message)
	rows, e := f.db.QueryContext(ctx, "SELECT id,data FROM hb_feishu_ingress WHERE kind='submit' AND done=0 AND task_id='' AND rowid<(SELECT rowid FROM hb_feishu_ingress WHERE id=?) ORDER BY rowid", source)
	if e != nil {
		return 0, e
	}
	var ids []string
	for rows.Next() {
		var id, raw string
		if e = rows.Scan(&id, &raw); e != nil {
			rows.Close()
			return 0, e
		}
		var candidate Inbound
		if json.Unmarshal([]byte(raw), &candidate) != nil {
			rows.Close()
			return 0, p.ErrInvalid
		}
		if candidate.Request.Origin == in.Request.Origin {
			ids = append(ids, id)
		}
	}
	e = rows.Err()
	rows.Close()
	if e != nil {
		return 0, e
	}
	tx, e := f.db.BeginTx(ctx, nil)
	if e != nil {
		return 0, e
	}
	defer tx.Rollback()
	count := 0
	for _, id := range ids {
		r, err := tx.ExecContext(ctx, "UPDATE hb_feishu_ingress SET done=1 WHERE id=? AND task_id='' AND done=0", id)
		if err != nil {
			return 0, err
		}
		n, _ := r.RowsAffected()
		count += int(n)
	}
	return count, tx.Commit()
}
