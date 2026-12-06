package feishu

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestSetupCapturesOnlyIdentityAndNeverAuthorizes(t *testing.T) {
	root := t.TempDir()
	capture, err := NewSetupCapture("app-synthetic", "frontend-synthetic", root)
	if err != nil {
		t.Fatal(err)
	}
	e := event(t, "message-private-synthetic", "private prompt never stored")
	if err = capture.Accept(context.Background(), e); err != nil {
		t.Fatal(err)
	}
	if err = capture.Accept(context.Background(), e); err != nil {
		t.Fatal(err)
	}
	raw, err := os.ReadFile(filepath.Join(root, "status.json"))
	if err != nil {
		t.Fatal(err)
	}
	var state SetupState
	if json.Unmarshal(raw, &state) != nil || len(state.Candidates) != 1 {
		t.Fatal("missing or duplicate identity")
	}
	if state.Candidates[0].Thread != "thread-synthetic" || state.Candidates[0].Frontend != "frontend-synthetic" {
		t.Fatal("incorrect scope")
	}
	for _, forbidden := range []string{"private prompt", "message-private-synthetic", "app_secret", "grants", "target"} {
		if strings.Contains(string(raw), forbidden) {
			t.Fatal("setup stored content or execution authority")
		}
	}
	info, _ := os.Stat(filepath.Join(root, "status.json"))
	if info.Mode().Perm() != 0600 {
		t.Fatal("private status permissions")
	}
	if err = capture.SetConnection("connected", 0); err != nil {
		t.Fatal(err)
	}
	restored, err := NewSetupCapture("app-synthetic", "frontend-synthetic", root)
	if err != nil || len(restored.state.Candidates) != 1 {
		t.Fatal("identity not durable", err)
	}
	if _, err = NewSetupCapture("other-app", "frontend-synthetic", root); err == nil {
		t.Fatal("reused another app's captured identities")
	}
}
func TestSetupRejectsOtherAppsBotsAndMismatchedTenants(t *testing.T) {
	capture, err := NewSetupCapture("app-synthetic", "frontend-synthetic", t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	other := event(t, "other-message", "text")
	other.EventV2Base.Header.AppID = "other-app"
	_ = capture.Accept(context.Background(), other)
	bot := event(t, "bot-message", "text")
	bot.Event.Sender.SenderType = new("bot")
	_ = capture.Accept(context.Background(), bot)
	tenant := event(t, "tenant-message", "text")
	tenant.Event.Sender.TenantKey = new("other-tenant")
	_ = capture.Accept(context.Background(), tenant)
	if len(capture.state.Candidates) != 0 {
		t.Fatal("captured an invalid identity")
	}
}
func TestSetupRejectsPublicStateDirectory(t *testing.T) {
	root := t.TempDir()
	if err := os.Chmod(root, 0755); err != nil {
		t.Fatal(err)
	}
	if _, err := NewSetupCapture("app-synthetic", "frontend-synthetic", root); err == nil {
		t.Fatal("accepted public private-identity directory")
	}
}
