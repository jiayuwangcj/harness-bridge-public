package feishu

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"path/filepath"
	"strings"
	"testing"
	"time"
	"unicode/utf8"

	p "github.com/jiayuwangcj/harness-bridge-public/pkg/protocol"
)

const markdownExample = "## 执行结果\n\n| 项目 | 状态 |\n| --- | --- |\n| **测试** | 通过 |\n| 部署 | 待执行 |\n\n- [x] 检查\n\n[说明](https://example.com)\n\n```go\nfmt.Println(\"中文🙂\")\n```"

func markdownContent(t *testing.T, raw string) string {
	t.Helper()
	var card struct {
		Schema   string          `json:"schema"`
		Elements json.RawMessage `json:"elements"`
		Body     struct {
			Elements []struct {
				Tag     string `json:"tag"`
				Content string `json:"content"`
			} `json:"elements"`
		} `json:"body"`
	}
	if err := json.Unmarshal([]byte(raw), &card); err != nil {
		t.Fatal(err)
	}
	if card.Schema != "2.0" || len(card.Elements) != 0 || len(card.Body.Elements) != 1 || card.Body.Elements[0].Tag != "markdown" {
		t.Fatal("model reply must use Card JSON 2.0 body Markdown, without legacy root elements")
	}
	if strings.Contains(raw, "background_style") || strings.Contains(raw, `"header"`) {
		t.Fatal("model Markdown must stay uncolored without an extra title")
	}
	return card.Body.Elements[0].Content
}

func TestModelMarkdownUsesV2ForGroupAndPrivateReplies(t *testing.T) {
	for _, source := range []messageSource{sourceModel, sourceManagement, sourceLegacy} {
		for _, thread := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/thread=%t", source, thread), func(t *testing.T) {
				c := configuration(filepath.Join(t.TempDir(), "front"))
				cl := &fakeClient{}
				calls := 0
				f := openTest(t, c, cl, func(_ context.Context, to, _ string, actualThread bool, raw string) error {
					calls++
					if to != "anchor" || actualThread != thread || markdownContent(t, raw) != markdownExample {
						t.Fatal("reply changed Markdown, recipient, or topic")
					}
					return nil
				})
				if err := f.sendFrom(t.Context(), "markdown-result", "anchor", thread, markdownExample, source); err != nil {
					t.Fatal(err)
				}
				if err := f.sendFrom(t.Context(), "markdown-result", "anchor", thread, markdownExample, source); err != nil || calls != 1 || cl.submissions != 0 {
					t.Fatal("repeated result delivery resent a message or submitted work", err)
				}
			})
		}
	}
}

func TestV2MarkdownKeepsLiteralCodeAndSafeImageLinks(t *testing.T) {
	text := markdownExample + "\n\n![diagram](https://example.com/a.png)\n`![example](x)`\n```md\n![literal](y)\n```\n<at id=all></at> <img src=x>"
	want := markdownExample + "\n\n[diagram](https://example.com/a.png)\n`![example](x)`\n```md\n![literal](y)\n```\n&lt;at id=all></at> &lt;img src=x>"
	if got := markdownContent(t, renderMessageCard(text, 16)); got != want {
		t.Fatal("new Markdown renderer changed code, retained an external image, or enabled a mention")
	}
}

func TestMarkdownDeliveryKeepsHistoricalPayloadAfterRestart(t *testing.T) {
	for _, version := range []int{0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16} {
		t.Run(fmt.Sprint(version), func(t *testing.T) {
			c := configuration(filepath.Join(t.TempDir(), "front"))
			cl := &fakeClient{}
			var payloads, ids []string
			transport := func(_ context.Context, _ string, id string, _ bool, raw string) error {
				payloads = append(payloads, raw)
				ids = append(ids, id)
				if len(payloads) == 1 {
					return p.ErrUnavailable // Platform may already have accepted it.
				}
				return nil
			}
			f, err := Open(t.Context(), c, cl, transport)
			if err != nil {
				t.Fatal(err)
			}
			original := renderMessageCard(markdownExample, version)
			part := p.Key("historical-markdown", "0")[:32]
			_, err = f.db.Exec("INSERT INTO hb_feishu_sent(id,fingerprint,first_attempt,render_version) VALUES(?,?,?,?)", part, p.Key("anchor", "false", original), time.Now().UnixMilli(), version)
			if err != nil {
				t.Fatal(err)
			}
			if err = f.sendFrom(t.Context(), "historical-markdown", "anchor", false, markdownExample, sourceModel); !errors.Is(err, p.ErrUnavailable) {
				t.Fatal(err)
			}
			_ = f.Close()
			f, err = Open(t.Context(), c, cl, transport)
			if err != nil {
				t.Fatal(err)
			}
			defer f.Close()
			// Another caller takes over delivery without the original model.
			if err = f.sendFrom(t.Context(), "historical-markdown", "anchor", false, markdownExample, sourceManagement); err != nil {
				t.Fatal(err)
			}
			if len(payloads) != 2 || payloads[0] != original || payloads[1] != original || ids[0] != ids[1] || cl.submissions != 0 {
				t.Fatal("upgrade rewrote an uncertain payload/UUID or reran work")
			}
			if err = f.sendFrom(t.Context(), "historical-markdown", "foreign-anchor", false, markdownExample, sourceModel); !errors.Is(err, p.ErrConflict) || len(payloads) != 2 {
				t.Fatal("recovery allowed delivery to another recipient")
			}
		})
	}
}

func TestLongV2MarkdownKeepsChunkFencesAndUTF8(t *testing.T) {
	text := markdownExample + "\n\n```go\n" + strings.Repeat("fmt.Println(\"中文🙂\")\n", 1000) + "```\n\n结束。"
	parts := split(text, 10000)
	if len(parts) < 2 {
		t.Fatal("long reply did not exercise segmentation")
	}
	for _, part := range parts {
		content := markdownContent(t, renderMessageCard(part, 16))
		if content != part || !utf8.ValidString(content) || updateFence(fenceState{}, content).marker != "" {
			t.Fatal("new renderer corrupted segmented code or Unicode")
		}
	}
}
