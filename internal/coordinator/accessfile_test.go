package coordinator

import (
	"context"
	"encoding/json"
	"github.com/jiayuwangcj/harness-bridge-public/internal/privatefile"
	p "github.com/jiayuwangcj/harness-bridge-public/pkg/protocol"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestPrivateAccessHotReloadAndFailClosed(t *testing.T) {
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "access.json")
	base := Credential{Token: strings.Repeat("b", 40), ID: "original-synthetic", Role: "frontend"}
	child := Credential{Token: strings.Repeat("c", 40), ID: "child-synthetic", Role: "frontend"}
	origin := p.Origin{Frontend: child.ID, Platform: "feishu", App: "app-synthetic", Tenant: "tenant-synthetic", Kind: "p2p", Chat: "chat-synthetic", Actor: "user-synthetic"}
	g := Grant{Subject: child.ID, Origin: origin, Target: p.Target{Node: "node-synthetic", Provider: "provider-synthetic", Capability: "turn"}, Workspace: "workspace-synthetic", Session: "session-synthetic"}
	a := FileAccess{Path: path, Credentials: Tokens{base}}
	write := func(b AccessBundle) {
		t.Helper()
		raw, _ := json.Marshal(b)
		if privatefile.Write(path, raw) != nil {
			t.Fatal("write access")
		}
	}
	if _, err := a.Authenticate(ctx, base.Token); err != nil {
		t.Fatal("missing optional file broke static identity")
	}
	if _, err := a.Authenticate(ctx, child.Token); err == nil {
		t.Fatal("missing file granted dynamic identity")
	}
	b := AccessBundle{Version: "hb.access.v1", Credentials: Tokens{child}, Grants: ACL{g}}
	write(b)
	who, err := a.Authenticate(ctx, child.Token)
	if err != nil {
		t.Fatal("hot-added identity absent")
	}
	req := p.Request{Origin: origin, Target: g.Target, Workspace: g.Workspace, Session: g.Session}
	if a.Authorize(ctx, who, req) != nil {
		t.Fatal("hot-added route absent")
	}
	write(AccessBundle{Version: "hb.access.v1"})
	if _, err := a.Authenticate(ctx, child.Token); err == nil {
		t.Fatal("revoked token accepted")
	}
	if a.Authorize(ctx, who, req) == nil {
		t.Fatal("revoked grant cached")
	}
	for _, c := range []Credential{{Token: child.Token, ID: child.ID, Role: "node"}, {Token: child.Token, ID: base.ID, Role: "frontend"}, {Token: base.Token, ID: child.ID, Role: "frontend"}} {
		b.Credentials = Tokens{c}
		write(b)
		if _, err := a.Authenticate(ctx, child.Token); err == nil {
			t.Fatal("dynamic identity elevated or shadowed static entry")
		}
	}
	if os.WriteFile(path, []byte(`{"version":"hb.access.v1","credentials":`), 0600) != nil {
		t.Fatal("write")
	}
	if _, err := a.Authenticate(ctx, child.Token); err == nil {
		t.Fatal("corrupt projection accepted")
	}
	if _, err := a.Authenticate(ctx, base.Token); err != nil {
		t.Fatal("corrupt optional projection disabled original bot")
	}
}
