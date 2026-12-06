package feishu

import (
	"context"
	"encoding/json"
	"strings"

	p "github.com/jiayuwangcj/harness-bridge-public/pkg/protocol"
)

type messageSource string

const (
	sourceLegacy     messageSource = ""
	sourceSystem     messageSource = "system"
	sourceWarning    messageSource = "system_warning"
	sourceError      messageSource = "system_error"
	sourceModel      messageSource = "model"
	sourceManagement messageSource = "management_model"
)

type replyMessage struct {
	Text   string
	Source messageSource
}

func (s messageSource) renderVersion() (int, error) {
	switch s {
	case sourceLegacy:
		return 16, nil
	case sourceSystem:
		return 13, nil
	case sourceWarning:
		return 14, nil
	case sourceError:
		return 15, nil
	case sourceModel:
		return 16, nil
	case sourceManagement:
		return 16, nil
	}
	return 0, p.ErrInvalid
}

// Versions 3–5 are frozen for retries of already attempted colored headers.
func legacySourceHeader(source messageSource, title string) map[string]any {
	color, label := "blue", "HB 系统"
	if source == sourceModel || source == sourceManagement {
		color, label = "green", "大模型回复"
	}
	if title != "" {
		label += " · " + title
	}
	return map[string]any{"template": color, "title": map[string]string{"tag": "plain_text", "content": label}}
}

func renderMessageCard(text string, version int) string {
	if version == 16 {
		return renderMarkdownCard(text)
	}
	if version == 10 {
		return renderCard(text, 2)
	}
	if version < 3 {
		return renderCard(text, version)
	}
	var card map[string]any
	_ = json.Unmarshal([]byte(renderCard(text, 2)), &card)
	// Automatic subjects repeat the first line of short receipts, and add a
	// truncated copy to long ones. Keep the body once; explicit status and
	// choice card headings are rendered separately. Versions 9–12 stay frozen
	// for uncertain sends whose platform UUID must keep its original payload.
	if version >= 13 {
		source := sourceSystem
		if version == 14 {
			source = sourceWarning
		} else if version == 15 {
			source = sourceError
		}
		applyPanel(card, source, "")
		raw, _ := json.Marshal(card)
		return string(raw)
	}
	source, title := sourceSystem, ""
	if version >= 6 {
		title = messageSubject(text)
		if version == 7 {
			source, title = sourceModel, "任务结果"
		} else if version == 8 {
			source, title = sourceManagement, "请确认下一步"
		}
		if version <= 8 {
			color := "blue-50"
			if source == sourceModel || source == sourceManagement {
				color = "green-50"
			}
			applyColoredPanel(card, color, title)
		} else {
			if version == 11 {
				source = sourceWarning
			}
			if version == 12 {
				source = sourceError
			}
			applyPanel(card, source, title)
		}
		raw, _ := json.Marshal(card)
		return string(raw)
	}
	if version == 4 {
		source = sourceModel
	} else if version == 5 {
		source, title = sourceManagement, "管理建议（未提交工程任务）"
	}
	card["header"] = legacySourceHeader(source, title)
	raw, _ := json.Marshal(card)
	return string(raw)
}

func messageSubject(text string) string {
	line := strings.TrimSpace(strings.SplitN(text, "\n", 2)[0])
	if strings.HasPrefix(line, "任务：") {
		return "任务结果"
	}
	line = strings.TrimRight(line, "。；：: ")
	if line == "{" || line == "[" {
		return "状态详情"
	}
	if strings.HasPrefix(line, "HB 系统") || strings.HasPrefix(line, "大模型回复") {
		return "操作结果"
	}
	runes := []rune(line)
	if len(runes) > 24 {
		line = string(runes[:24]) + "…"
	}
	if line == "" {
		return "操作结果"
	}
	return line
}

// Card JSON 1.0 exposes background colors on containers, not the outer shell.
// Keep the heading and every body/control element in one colored container.
func applyPanel(card map[string]any, source messageSource, title string) {
	if source == sourceModel || source == sourceManagement || source == sourceLegacy {
		if title != "" {
			elements, _ := card["elements"].([]any)
			card["elements"] = append([]any{map[string]any{"tag": "div", "text": map[string]string{"tag": "plain_text", "content": title}}}, elements...)
		}
		return
	}
	color := "blue-50"
	if source == sourceWarning {
		color = "orange-50"
	}
	if source == sourceError {
		color = "red-50"
	}
	applyColoredPanel(card, color, title)
}

// Keep versions 6–8 byte-for-byte stable for uncertain delivery retries.
func applyColoredPanel(card map[string]any, color, title string) {
	delete(card, "header")
	elements, _ := card["elements"].([]any)
	for i, element := range elements {
		row, ok := element.(map[string]any)
		if !ok || row["tag"] != "action" {
			continue
		}
		actions, _ := row["actions"].([]any)
		columns := make([]any, 0, len(actions))
		for _, button := range actions {
			columns = append(columns, map[string]any{"tag": "column", "width": "weighted", "weight": 1, "vertical_align": "top", "background_style": color, "elements": []any{button}})
		}
		// Feishu accepts buttons and nested columns here, but rejects the
		// legacy action module inside a column (API error 200410).
		elements[i] = map[string]any{"tag": "column_set", "flex_mode": "none", "background_style": color, "columns": columns}
	}
	if title != "" {
		elements = append([]any{map[string]any{"tag": "div", "text": map[string]string{"tag": "plain_text", "content": title}}}, elements...)
	}
	card["elements"] = []any{map[string]any{"tag": "column_set", "flex_mode": "none", "background_style": color, "columns": []any{map[string]any{"tag": "column", "width": "weighted", "weight": 1, "vertical_align": "top", "background_style": color, "elements": elements}}}}
}

// Older receipts can contain both model clarification and host acknowledgements.
// Keep their unknown provenance unstyled; new receipts record their source.
func (f *Frontend) openPresentation(ctx context.Context) error {
	rows, err := f.db.QueryContext(ctx, "PRAGMA table_info(hb_feishu_receipts)")
	if err != nil {
		return err
	}
	found := false
	for rows.Next() {
		var cid, required, pk int
		var name, kind string
		var defaultValue any
		if err = rows.Scan(&cid, &name, &kind, &required, &defaultValue, &pk); err != nil {
			break
		}
		found = found || name == "source"
	}
	if e := rows.Err(); err == nil {
		err = e
	}
	rows.Close()
	if err == nil && !found {
		_, err = f.db.ExecContext(ctx, "ALTER TABLE hb_feishu_receipts ADD COLUMN source TEXT NOT NULL DEFAULT ''")
	}
	if err != nil {
		return err
	}
	_, err = f.db.ExecContext(ctx, `CREATE TABLE IF NOT EXISTS hb_feishu_result_messages(id TEXT PRIMARY KEY,fingerprint TEXT NOT NULL,text TEXT NOT NULL,source TEXT NOT NULL,ready INTEGER NOT NULL DEFAULT 0)`)
	return err
}
