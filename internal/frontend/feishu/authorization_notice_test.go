package feishu

import (
	"strings"
	"testing"

	p "github.com/jiayuwangcj/harness-bridge-public/pkg/protocol"
)

func TestAuthorizationNoticeContainsOnlyScopedOperationID(t *testing.T) {
	c, client, initial := lifecycleFixture(t, "authorization_required", "authorization_required", "authorization_required")
	id := p.Key("synthetic-authorization")
	client.events[0].Result.Progress, client.events[0].Result.OutputSource = id, "system"
	client.events[1].Result.Progress, client.events[1].Result.OutputSource = id, "system"
	client.events[2].Result.Progress, client.events[2].Result.OutputSource = "untrusted arbitrary value", "system"
	f := openLifecycle(t, c, client, nil)
	if err := f.trackTask(t.Context(), initial); err != nil {
		t.Fatal(err)
	}
	if err := f.ProgressOnce(t.Context()); err != nil {
		t.Fatal(err)
	}
	var count int
	var text string
	if err := f.db.QueryRow("SELECT count(*), coalesce(max(text),'') FROM hb_feishu_receipts WHERE id LIKE 'authorization:%'").Scan(&count, &text); err != nil {
		t.Fatal(err)
	}
	if count != 1 || !strings.Contains(text, id) || strings.Contains(text, "untrusted") {
		t.Fatalf("invalid authorization notice count: %d", count)
	}
}

func TestRemoteAuthorizationNoticeUsesConfiguredApprovalOrigin(t *testing.T) {
	c, client, initial := lifecycleFixture(t, "authorization_remote", "authorization_remote")
	c.AuthorizationURL = "https://authorization.example.test/hb-authorization"
	id := p.Key("remote-authorization")
	client.events[0].Result.Progress, client.events[0].Result.OutputSource = id, "system"
	client.events[1].Result.Progress, client.events[1].Result.OutputSource = p.Key("untrusted-authorization"), "model"
	f := openLifecycle(t, c, client, nil)
	if err := f.trackTask(t.Context(), initial); err != nil {
		t.Fatal(err)
	}
	if err := f.ProgressOnce(t.Context()); err != nil {
		t.Fatal(err)
	}
	var count int
	var text string
	if err := f.db.QueryRow("SELECT count(*), coalesce(max(text),'') FROM hb_feishu_receipts WHERE id LIKE 'authorization:%'").Scan(&count, &text); err != nil {
		t.Fatal(err)
	}
	if count != 1 || !strings.Contains(text, "https://authorization.example.test/hb-authorization/approve/"+id) {
		t.Fatalf("expected one host-configured authorization link, got %d", count)
	}
}
