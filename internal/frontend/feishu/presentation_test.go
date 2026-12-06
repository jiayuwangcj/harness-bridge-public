package feishu

import (
	"context"
	"encoding/json"
	"errors"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/jiayuwangcj/harness-bridge-public/pkg/port"
	p "github.com/jiayuwangcj/harness-bridge-public/pkg/protocol"
)

func checkSourceHeader(t *testing.T, raw, color, label string) {
	t.Helper()
	var card struct {
		Header struct {
			Template string `json:"template"`
			Title    struct {
				Content string `json:"content"`
			} `json:"title"`
		} `json:"header"`
		Elements []struct {
			Background string `json:"background_style"`
		} `json:"elements"`
	}
	if json.Unmarshal([]byte(raw), &card) != nil {
		t.Fatal("invalid source card")
	}
	if color != "" && len(card.Elements) == 1 && card.Elements[0].Background == color+"-50" && card.Header.Title.Content == "" {
		return
	}
	if card.Header.Template != color || !strings.HasPrefix(card.Header.Title.Content, label) {
		t.Fatal("message source was lost or attributed to its body")
	}
}

func TestSystemNoticesDoNotRepeatBodyAsHeading(t *testing.T) {
	texts := []string{
		"已恢复执行，正在继续原任务，无需重新发送。",
		pauseNotice("usageLimitExceeded"),
		"操作失败，请稍后查询状态。",
		"配置已保存。\n新配置将在下一轮生效。",
	}
	for _, source := range []messageSource{sourceSystem, sourceWarning, sourceError} {
		version, err := source.renderVersion()
		if err != nil {
			t.Fatal(err)
		}
		for _, text := range texts {
			var card any
			if err := json.Unmarshal([]byte(renderMessageCard(text, version)), &card); err != nil {
				t.Fatal(err)
			}
			var visible []string
			var walk func(any)
			walk = func(value any) {
				switch v := value.(type) {
				case map[string]any:
					if content, ok := v["content"].(string); ok {
						visible = append(visible, content)
					}
					for _, child := range v {
						walk(child)
					}
				case []any:
					for _, child := range v {
						walk(child)
					}
				}
			}
			walk(card)
			if len(visible) != 1 || visible[0] != text {
				t.Fatalf("notice must display its complete body once: source=%s", source)
			}
		}
	}
}

func TestResultAttributionUsesExplicitSourceIncludingFailuresAndLegacy(t *testing.T) {
	for _, tc := range []struct{ name, source, text, color, label string }{
		{"model", "model", "HB 系统：这是模型写的文字", "", ""},
		{"program-error", "system", "大模型回复：这是程序写的错误说明", "red", ""},
		{"empty-result", "model", "", "red", ""},
		{"old-unknown", "", "旧结果没有来源字段", "", ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := configuration(filepath.Join(t.TempDir(), "front"))
			cl := &fakeClient{task: p.Task{ID: "task", Request: p.Request{Origin: c.Routes[0].Origin, Workspace: c.Routes[0].Workspace, WorkspacePath: c.Routes[0].Binding.Path, Session: c.Routes[0].Session, Target: c.Routes[0].Target, RequestID: "anchor"}}}
			calls := 0
			f := openTest(t, c, cl, func(_ context.Context, _, _ string, _ bool, raw string) error {
				calls++
				checkSourceHeader(t, raw, tc.color, tc.label)
				return nil
			})
			out, _ := json.Marshal(map[string]string{"text": tc.text})
			d := p.Delivery{ID: "delivery", TaskID: "task", Origin: c.Routes[0].Origin, State: p.Failed, Result: &p.Result{Output: out, OutputSource: tc.source}}
			if err := f.Deliver(t.Context(), d); err != nil || calls != 1 {
				t.Fatal("result delivery failed", err)
			}
		})
	}
}

func TestColoredAndLegacyRetriesKeepPayloadAndUUIDAfterRestart(t *testing.T) {
	for _, legacyVersion := range []int{0, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15} {
		t.Run(map[int]string{0: "panel", 2: "legacy", 3: "old-system-header", 4: "old-model-header", 5: "old-management-header", 6: "old-system-panel", 7: "old-model-panel", 8: "old-management-panel", 9: "old-blue", 10: "plain", 11: "old-orange", 12: "old-red", 13: "blue-once", 14: "orange-once", 15: "red-once"}[legacyVersion], func(t *testing.T) {
			c := configuration(filepath.Join(t.TempDir(), "front"))
			cl := &fakeClient{}
			var payloads, uuids []string
			transport := func(_ context.Context, _, uuid string, _ bool, raw string) error {
				payloads = append(payloads, raw)
				uuids = append(uuids, uuid)
				if len(payloads) == 1 {
					return p.ErrUnavailable
				}
				return nil
			}
			f, err := Open(t.Context(), c, cl, transport)
			if err != nil {
				t.Fatal(err)
			}
			text := "HB 系统只是模型正文中的词语"
			if legacyVersion > 0 {
				raw := renderMessageCard(text, legacyVersion)
				part := p.Key("stable-source", "0")[:32]
				_, err = f.db.Exec("INSERT INTO hb_feishu_sent(id,fingerprint,first_attempt,render_version) VALUES(?,?,?,?)", part, p.Key("anchor", "false", raw), time.Now().UnixMilli(), legacyVersion)
				if err != nil {
					t.Fatal(err)
				}
			}
			if err = f.sendFrom(t.Context(), "stable-source", "anchor", false, text, sourceModel); !errors.Is(err, p.ErrUnavailable) {
				t.Fatal(err)
			}
			_ = f.Close()
			f, err = Open(t.Context(), c, cl, transport)
			if err != nil {
				t.Fatal(err)
			}
			defer f.Close()
			if err = f.sendFrom(t.Context(), "stable-source", "anchor", false, text, sourceSystem); err != nil {
				t.Fatal(err)
			}
			if len(payloads) != 2 || payloads[0] != payloads[1] || uuids[0] != uuids[1] {
				t.Fatal("retry changed original presentation or idempotency key")
			}
			if legacyVersion == 0 || legacyVersion == 2 || legacyVersion == 10 {
				checkSourceHeader(t, payloads[1], "", "")
			} else if legacyVersion == 3 || legacyVersion == 6 {
				checkSourceHeader(t, payloads[1], "blue", "HB 系统")
			} else if legacyVersion >= 9 {
				color := map[int]string{9: "blue", 11: "orange", 12: "red", 13: "blue", 14: "orange", 15: "red"}[legacyVersion]
				checkSourceHeader(t, payloads[1], color, "")
			} else {
				checkSourceHeader(t, payloads[1], "green", "大模型回复")
			}
		})
	}
}

func TestManagementModelAdviceAndHostReceiptRecoverIndependently(t *testing.T) {
	c := dialogueConfig(t)
	cl := dialogueClient(t, c)
	plans := 0
	fail := true
	systemCalls, modelCalls := 0, 0
	transport := func(_ context.Context, _, _ string, _ bool, raw string) error {
		if !strings.Contains(raw, `"background_style"`) {
			modelCalls++
			checkSourceHeader(t, raw, "", "")
			if fail {
				return p.ErrUnavailable
			}
		} else {
			systemCalls++
			checkSourceHeader(t, raw, "blue", "HB 系统")
		}
		return nil
	}
	f, err := Open(t.Context(), c, cl, transport)
	if err != nil {
		t.Fatal(err)
	}
	f.planner = testPlanner(func(context.Context, port.DialogueInput) (port.DialoguePlan, error) {
		plans++
		return port.DialoguePlan{Calls: []port.DialogueCall{{Name: "help"}}, Clarification: "HB 系统：请选择一个目录。"}, nil
	})
	if err = f.Accept(t.Context(), managementEvent(t, "source-question", "应该选择哪个目录")); err != nil {
		t.Fatal(err)
	}
	if err = f.DialogueOnce(t.Context()); err != nil {
		t.Fatal(err)
	}
	if err = f.ReceiptOnce(t.Context()); !errors.Is(err, p.ErrUnavailable) {
		t.Fatal("missing uncertain model reply")
	}
	_ = f.Close()
	f, err = Open(t.Context(), c, cl, transport)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	f.planner = testPlanner(func(context.Context, port.DialogueInput) (port.DialoguePlan, error) {
		t.Fatal("delivery recovery repeated management inference")
		return port.DialoguePlan{}, nil
	})
	fail = false
	if err = f.ReceiptOnce(t.Context()); err != nil {
		t.Fatal(err)
	}
	if err = f.DialogueOnce(t.Context()); err != nil {
		t.Fatal(err)
	}
	if systemCalls != 1 || modelCalls != 2 || plans != 1 || cl.submissions != 0 {
		t.Fatal("mixed authorship or replayed model/tool work")
	}
}

func TestLegacyReceiptMigrationDoesNotInventAuthorship(t *testing.T) {
	c := configuration(filepath.Join(t.TempDir(), "front"))
	cl := &fakeClient{}
	f, err := Open(t.Context(), c, cl, nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = f.db.Exec("ALTER TABLE hb_feishu_receipts DROP COLUMN source"); err != nil {
		t.Fatal(err)
	}
	if _, err = f.db.Exec("INSERT INTO hb_feishu_receipts(id,message,thread,text,request) VALUES('legacy','anchor',0,'old mixed reply','{}')"); err != nil {
		t.Fatal(err)
	}
	_ = f.Close()
	f, err = Open(t.Context(), c, cl, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	var source string
	if err = f.db.QueryRow("SELECT source FROM hb_feishu_receipts WHERE id='legacy'").Scan(&source); err != nil || source != "" {
		t.Fatal("migration invented source for a historical reply", err)
	}
}
