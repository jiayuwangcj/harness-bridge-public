package feishu

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	p "github.com/jiayuwangcj/harness-bridge-public/pkg/protocol"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestPrivateQuoteUsesExistingRouteAndControls(t *testing.T) {
	c := configuration(filepath.Join(t.TempDir(), "front"))
	c.Routes[0].Origin.Kind = "p2p"
	c.Routes[0].Origin.Thread = ""
	client := &fakeClient{}
	f := openTest(t, c, client, func(context.Context, string, string, bool, string) error { return nil })
	e := event(t, "quote-synthetic", "hello")
	e.Event.Message.ChatType = new("p2p")
	e.Event.Message.ThreadId = nil
	e.Event.Message.RootId = new("root-synthetic")
	if err := f.Accept(context.Background(), e); err != nil {
		t.Fatal(err)
	}
	if err := f.SubmitOnce(context.Background()); err != nil || client.submissions != 1 || client.task.Request.Origin != c.Routes[0].Origin {
		t.Fatal("private quote silently discarded", err)
	}
	stop := event(t, "quoted-stop-synthetic", "/stop task-synthetic")
	stop.Event.Message.ChatType = new("p2p")
	stop.Event.Message.ThreadId = nil
	stop.Event.Message.RootId = new("root-synthetic")
	_ = f.Accept(context.Background(), stop)
	if err := f.ControlOnce(context.Background()); err != nil || client.controls != 1 {
		t.Fatal("quoted control lost conversation", err)
	}
	e.Event.Message.ThreadId = new("actual-other-thread")
	if _, err := f.Normalize(e); !errors.Is(err, p.ErrForbidden) {
		t.Fatal("actual topic was merged into private chat")
	}
	if err := f.diagnostics.write(); err != nil {
		t.Fatal(err)
	}
	raw, err := os.ReadFile(filepath.Join(c.StateDir, "diagnostics.json"))
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(raw), "quote-synthetic") || strings.Contains(string(raw), "hello") || strings.Contains(string(raw), c.Routes[0].Origin.Actor) {
		t.Fatal("diagnostics contains private content or identity")
	}
}
func TestImagesBecomeLinksWithoutChangingCode(t *testing.T) {
	input := "![diagram](https://images.invalid/a.png)\n`![literal](x)`\n```md\n![code](y)\n```\n![last](z)"
	want := "[diagram](https://images.invalid/a.png)\n`![literal](x)`\n```md\n![code](y)\n```\n[last](z)"
	if got := imageLinks(input); got != want {
		t.Fatal("image conversion changed code or retained image")
	}
	var card struct {
		Elements []struct {
			Tag  string `json:"tag"`
			Text struct {
				Tag     string `json:"tag"`
				Content string `json:"content"`
			} `json:"text"`
		} `json:"elements"`
	}
	if json.Unmarshal([]byte(renderCard(input, 2)), &card) != nil || card.Elements[0].Tag != "div" || card.Elements[0].Text.Tag != "plain_text" || card.Elements[0].Text.Content != input {
		t.Fatal("literal image examples still parsed or code changed")
	}
}
func TestLegacyRejectedImageDeliveryMigratesWithoutExecutionOrUUIDChange(t *testing.T) {
	ctx := context.Background()
	c := configuration(filepath.Join(t.TempDir(), "front"))
	client := &fakeClient{}
	text := "answer ![diagram](https://images.invalid/a.png)"
	part := p.Key("result:delivery-synthetic", "0")[:32]
	old := renderCard(text, 0)
	oldFingerprint := p.Key("message-synthetic", "true", old)
	calls := 0
	var uuids []string
	f := openTest(t, c, client, func(_ context.Context, to, uuid string, thread bool, content string) error {
		calls++
		uuids = append(uuids, uuid)
		if to != "message-synthetic" || !thread {
			t.Fatal("changed recipient or topic")
		}
		if calls == 1 {
			if content != old {
				t.Fatal("legacy request changed before rejection")
			}
			return &sendError{Code: 230099, MissingImageKey: true}
		}
		if strings.Contains(content, "![diagram]") {
			t.Fatal("invalid image still in repaired card")
		}
		return nil
	})
	_, err := f.db.ExecContext(ctx, "INSERT INTO hb_feishu_sent(id,fingerprint,first_attempt,render_version) VALUES(?,?,?,0)", part, oldFingerprint, time.Now().UnixMilli())
	if err != nil {
		t.Fatal(err)
	}
	if err = f.send(ctx, "result:delivery-synthetic", "message-synthetic", true, text); err == nil || calls != 1 {
		t.Fatal("repair sent an untracked second request")
	}
	if err = f.send(ctx, "result:delivery-synthetic", "message-synthetic", true, text); err != nil || calls != 2 || uuids[0] != uuids[1] {
		t.Fatal("recovery lost stable UUID", err)
	}
	if err = f.send(ctx, "result:delivery-synthetic", "message-synthetic", true, text); err != nil || calls != 2 {
		t.Fatal("delivered segment sent again")
	}
	var repairs int
	_ = f.db.QueryRowContext(ctx, "SELECT count(*) FROM hb_feishu_render_repairs").Scan(&repairs)
	if repairs != 1 || client.submissions != 0 {
		t.Fatal("missing repair audit or model execution replayed")
	}
}
func TestUncertainOrUnrelatedCardFailureDoesNotRewriteDelivery(t *testing.T) {
	for _, failure := range []error{p.ErrUnavailable, &sendError{Code: 230099}, &sendError{Code: 230027}} {
		c := configuration(filepath.Join(t.TempDir(), "front"))
		f := openTest(t, c, &fakeClient{}, func(context.Context, string, string, bool, string) error { return failure })
		text := "![diagram](https://images.invalid/a.png)"
		part := p.Key("legacy", "0")[:32]
		fingerprint := p.Key("message-synthetic", "true", renderCard(text, 0))
		_, err := f.db.Exec("INSERT INTO hb_feishu_sent(id,fingerprint,first_attempt) VALUES(?,?,?)", part, fingerprint, time.Now().UnixMilli())
		if err != nil {
			t.Fatal(err)
		}
		_ = f.send(context.Background(), "legacy", "message-synthetic", true, text)
		var version, repairs int
		_ = f.db.QueryRow("SELECT render_version FROM hb_feishu_sent WHERE id=?", part).Scan(&version)
		_ = f.db.QueryRow("SELECT count(*) FROM hb_feishu_render_repairs").Scan(&repairs)
		if version != 0 || repairs != 0 {
			t.Fatal("uncertain or unrelated failure allowed payload mutation")
		}
	}
}
func TestNewImageDeliveryUsesSafeRendererInitially(t *testing.T) {
	c := configuration(filepath.Join(t.TempDir(), "front"))
	f := openTest(t, c, &fakeClient{}, func(_ context.Context, _ string, _ string, _ bool, raw string) error {
		var v any
		if json.Unmarshal([]byte(raw), &v) != nil {
			t.Fatal("invalid card")
		}
		markdown := 0
		var walk func(any)
		walk = func(v any) {
			switch v := v.(type) {
			case map[string]any:
				if v["tag"] == "markdown" {
					markdown++
					if strings.Contains(fmt.Sprint(v["content"]), "![image]") {
						t.Fatal("unsafe markdown image in initial card")
					}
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
		walk(v)
		if markdown == 0 {
			t.Fatal("missing rendered response")
		}
		return nil
	})
	if err := f.send(context.Background(), "new", "message-synthetic", false, "![image](https://images.invalid/a.png)"); err != nil {
		t.Fatal(err)
	}
}
