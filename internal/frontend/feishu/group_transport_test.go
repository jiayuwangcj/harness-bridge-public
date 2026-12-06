package feishu

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	p "github.com/jiayuwangcj/harness-bridge-public/pkg/protocol"
	lark "github.com/larksuite/oapi-sdk-go/v3"
)

func TestPinnedGroupSDKNameAndAnnouncementSectionContract(t *testing.T) {
	name := "Existing group"
	announcement := ""
	creates, updates := 0, 0
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if strings.Contains(r.URL.Path, "tenant_access_token") {
			fmt.Fprint(w, `{"code":0,"tenant_access_token":"fake-group-token","expire":7200}`)
			return
		}
		if r.Header.Get("Authorization") != "Bearer fake-group-token" {
			t.Error("missing correct application token")
		}
		var body map[string]json.RawMessage
		if r.Method != http.MethodGet {
			if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
				t.Error("invalid SDK body")
			}
		}
		switch {
		case r.URL.Path == "/open-apis/im/v1/chats/synthetic-group":
			if r.Method == http.MethodPut {
				_ = json.Unmarshal(body["name"], &name)
				if len(body) != 1 {
					t.Error("group update changed unrelated fields")
				}
			}
			_ = json.NewEncoder(w).Encode(map[string]any{"code": 0, "data": map[string]string{"name": name, "description": "Existing description"}})
		case r.URL.Path == "/open-apis/docx/v1/chats/synthetic-group/announcement":
			fmt.Fprint(w, `{"code":0,"data":{"revision_id":3,"announcement_type":"docx"}}`)
		case strings.HasSuffix(r.URL.Path, "/children") && r.Method == http.MethodGet:
			items := []any{map[string]any{"block_id": "unrelated-user-content", "text": map[string]any{"elements": []any{map[string]any{"text_run": map[string]string{"content": "User's existing announcement"}}}}}}
			if announcement != "" {
				items = append(items, map[string]any{"block_id": "managed-announcement-block", "text": map[string]any{"elements": []any{map[string]any{"text_run": map[string]string{"content": announcementHeading + announcement}}}}})
			}
			_ = json.NewEncoder(w).Encode(map[string]any{"code": 0, "data": map[string]any{"items": items, "has_more": false}})
		case strings.HasSuffix(r.URL.Path, "/children") && r.Method == http.MethodPost:
			creates++
			if r.URL.Query().Get("client_token") != "stable-announcement-id" || r.URL.Query().Get("revision_id") != "3" {
				t.Error("missing stable intent/revision")
			}
			if !strings.Contains(string(body["children"]), "工程信息") || !strings.Contains(string(body["children"]), "Project instructions") {
				t.Error("incorrect new section")
			}
			announcement = "Project instructions"
			fmt.Fprint(w, `{"code":0,"data":{"children":[{"block_id":"managed-announcement-block"}]}}`)
		case strings.HasSuffix(r.URL.Path, "/batch_update") && r.Method == http.MethodPatch:
			updates++
			if !strings.Contains(string(body["requests"]), "managed-announcement-block") || strings.Contains(string(body["requests"]), "unrelated-user-content") {
				t.Error("announcement overwrote other content")
			}
			announcement = "Updated project instructions"
			fmt.Fprint(w, `{"code":0,"data":{}}`)
		default:
			t.Errorf("unexpected SDK method/path: %s %s", r.Method, r.URL.Path)
			w.WriteHeader(404)
		}
	}))
	defer server.Close()
	api := lark.NewClient("group-sdk-contract", "fake-secret", lark.WithOpenBaseUrl(server.URL), lark.WithLogger(quietLogger{}), lark.WithHttpClient(&http.Client{Timeout: time.Second, Transport: groupRoundTripper{base: http.DefaultTransport}}))
	g := groupFields{api: api}
	origin := p.Origin{Kind: "group", Chat: "synthetic-group"}
	previous, err := g.ReadConversationField(t.Context(), origin, "name")
	if err != nil || previous.Value != name {
		t.Fatal("group name read failed", err)
	}
	if _, err := g.WriteConversationField(t.Context(), origin, p.ConversationChange{ID: "stable-name", Field: "name", Value: "Engineering group"}, previous); err != nil || name != "Engineering group" {
		t.Fatal("group name update failed", err)
	}
	previous, err = g.ReadConversationField(t.Context(), origin, "announcement")
	if err != nil || previous.Reference != "" {
		t.Fatal("initial announcement read failed", err)
	}
	if _, err := g.WriteConversationField(t.Context(), origin, p.ConversationChange{ID: "stable-announcement-id", Field: "announcement", Value: "Project instructions"}, previous); err != nil {
		t.Fatal("announcement create failed", err)
	}
	previous, err = g.ReadConversationField(t.Context(), origin, "announcement")
	if err != nil || previous.Value != "Project instructions" || previous.Reference != "managed-announcement-block" {
		t.Fatal("new reader could not find managed section", err)
	}
	if _, err := g.WriteConversationField(t.Context(), origin, p.ConversationChange{ID: "next-announcement", Field: "announcement", Value: "Updated project instructions"}, previous); err != nil || creates != 1 || updates != 1 {
		t.Fatal("existing announcement was recreated", err)
	}
}

func TestPinnedGroupSDKCreateBindsActorBotManagerAndStableUUID(t *testing.T) {
	creates := 0
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if strings.Contains(r.URL.Path, "tenant_access_token") {
			fmt.Fprint(w, `{"code":0,"tenant_access_token":"fake-create-token","expire":7200}`)
			return
		}
		creates++
		if r.Method != "POST" || r.URL.Path != "/open-apis/im/v1/chats" || r.URL.Query().Get("user_id_type") != "open_id" || r.URL.Query().Get("set_bot_manager") != "true" || r.URL.Query().Get("uuid") != p.Key("create")[:32] {
			t.Error("wrong create contract")
		}
		var b struct {
			Name  string   `json:"name"`
			Owner string   `json:"owner_id"`
			Users []string `json:"user_id_list"`
			Bots  []string `json:"bot_id_list"`
			Type  string   `json:"chat_type"`
		}
		if json.NewDecoder(r.Body).Decode(&b) != nil || b.Name != "HA 实验室" || b.Owner != "paired-user" || len(b.Users) != 1 || b.Users[0] != b.Owner || len(b.Bots) != 0 || b.Type != "private" {
			t.Error("unbound creation identity or members")
		}
		fmt.Fprint(w, `{"code":0,"data":{"chat_id":"synthetic-created"}}`)
	}))
	defer server.Close()
	api := lark.NewClient("synthetic-create-contract", "fake-secret", lark.WithOpenBaseUrl(server.URL), lark.WithLogger(quietLogger{}), lark.WithHttpClient(&http.Client{Timeout: time.Second, Transport: groupRoundTripper{base: http.DefaultTransport}}))
	g := groupFields{api: api}
	o := p.Origin{Frontend: "f", Platform: "feishu", App: "a", Tenant: "t", Kind: "p2p", Chat: "private", Actor: "paired-user"}
	created, err := g.CreateConversation(t.Context(), o, p.Key("create"), "HA 实验室")
	if err != nil || created.Kind != "group" || created.Chat != "synthetic-created" || created.Actor != o.Actor || creates != 1 {
		t.Fatal("create failed", err)
	}
}

func TestGroupAccessUsesActualBotManagerAndTenantScopeEvidence(t *testing.T) {
	full, fail := false, false
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if strings.Contains(r.URL.Path, "tenant_access_token") {
			fmt.Fprint(w, `{"code":0,"tenant_access_token":"fake-access-token","expire":7200}`)
			return
		}
		switch r.URL.Path {
		case "/open-apis/im/v1/chats/synthetic-access":
			fmt.Fprint(w, `{"code":0,"data":{"name":"second-project","owner_id":"paired-owner","bot_manager_id_list":["synthetic-access-app"]}}`)
		case "/open-apis/application/v6/scopes":
			if fail {
				fmt.Fprint(w, `{"code":99991672}`)
				return
			}
			items := []any{map[string]any{"scope_name": "im:message.group_at_msg:readonly", "grant_status": 1}}
			if full {
				items = append(items, map[string]any{"scope_name": "im:message.group_msg", "grant_status": 1})
			}
			_ = json.NewEncoder(w).Encode(map[string]any{"code": 0, "data": map[string]any{"scopes": items}})
		default:
			t.Errorf("unexpected read %s", r.URL.Path)
			w.WriteHeader(404)
		}
	}))
	defer server.Close()
	api := lark.NewClient("synthetic-access-app", "fake-secret", lark.WithOpenBaseUrl(server.URL), lark.WithLogger(quietLogger{}))
	g := groupFields{api: api, bot: "own-bot-open-id"}
	o := p.Origin{Frontend: "f", Platform: "feishu", App: "synthetic-access-app", Tenant: "t", Kind: "group", Chat: "synthetic-access", Actor: "paired-owner"}
	a, err := g.ReadConversationAccess(t.Context(), o)
	if err != nil || a.BotRole != "administrator" || a.ReadAll || !a.ReadAllKnown || a.Name != "second-project" {
		t.Fatal("role/permission fabricated", err)
	}
	name, err := g.ReadConversationField(t.Context(), o, "name")
	if err != nil || name.BotRole != "administrator" {
		t.Fatal("native tool loses actual role", err)
	}
	full = true
	a, err = g.ReadConversationAccess(t.Context(), o)
	if err != nil || !a.ReadAll {
		t.Fatal("new grant not observed", err)
	}
	fail = true
	a, err = g.ReadConversationAccess(t.Context(), o)
	if err == nil || a.ReadAllKnown || a.ReadAll || a.BotRole != "administrator" {
		t.Fatal("read failure fabricated scope status")
	}
}

func TestGroupStatusDirectSendUsesGroupChatAndNoMentionAnchor(t *testing.T) {
	creates := 0
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if strings.Contains(r.URL.Path, "tenant_access_token") {
			fmt.Fprint(w, `{"code":0,"tenant_access_token":"fake-panel-token","expire":7200}`)
			return
		}
		creates++
		var b struct {
			Receive string `json:"receive_id"`
			UUID    string `json:"uuid"`
			Type    string `json:"msg_type"`
		}
		if r.URL.Path != "/open-apis/im/v1/messages" || r.URL.Query().Get("receive_id_type") != "chat_id" || json.NewDecoder(r.Body).Decode(&b) != nil || b.Receive != "synthetic-panel-group" || b.UUID != "stable-group-panel" || b.Type != "interactive" {
			t.Error("incorrect direct status target")
		}
		fmt.Fprint(w, `{"code":0,"data":{"message_id":"synthetic-panel-message"}}`)
	}))
	defer server.Close()
	api := lark.NewClient("synthetic-panel-app", "fake-secret", lark.WithOpenBaseUrl(server.URL), lark.WithLogger(quietLogger{}), lark.WithHttpClient(&http.Client{Transport: peerRoundTripper{base: http.DefaultTransport}}))
	send := groupPanelSender(nil, nil, api.Im.Message.Create)
	in := Inbound{Request: p.Request{Origin: p.Origin{Kind: "group", Chat: "synthetic-panel-group"}}}
	message, err := send(t.Context(), in, "", "stable-group-panel", `{"elements":[]}`)
	if err != nil || message != "synthetic-panel-message" || creates != 1 {
		t.Fatal("status requires @ anchor", err)
	}
}

func TestUnknownDirectGroupPanelWriteCannotBeReplayedByTransport(t *testing.T) {
	calls := 0
	transport := peerRoundTripper{base: artifactRoundTripFunc(func(r *http.Request) (*http.Response, error) {
		calls++
		if r.GetBody != nil {
			t.Error("replayable direct group body")
		}
		return nil, p.ErrUnavailable
	})}
	ctx := context.WithValue(t.Context(), peerSendKey{}, new(atomic.Int32))
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, "https://example.invalid/open-apis/im/v1/messages", strings.NewReader(`{"receive_id":"group"}`))
	if err != nil {
		t.Fatal(err)
	}
	for range 2 {
		if _, err = transport.RoundTrip(req); err == nil {
			t.Fatal("lost write should fail")
		}
	}
	if calls != 1 {
		t.Fatal("uncertain direct group send replayed")
	}
}

func TestGroupWriteTransportRejectsSDKReplayAndBodyReplay(t *testing.T) {
	calls := 0
	transport := groupRoundTripper{base: artifactRoundTripFunc(func(r *http.Request) (*http.Response, error) {
		calls++
		if r.GetBody != nil {
			t.Error("write retained replayable body")
		}
		return &http.Response{StatusCode: 200, Body: http.NoBody, Header: http.Header{}}, nil
	})}
	for _, path := range []string{"/open-apis/im/v1/chats/group", "/open-apis/docx/v1/chats/group/announcement/blocks/group/children"} {
		ctx := context.WithValue(t.Context(), groupWriteKey{}, new(atomic.Int32))
		r, _ := http.NewRequestWithContext(ctx, http.MethodPut, "https://example.test"+path, strings.NewReader(`{}`))
		before := calls
		if _, err := transport.RoundTrip(r); err != nil {
			t.Fatal(err)
		}
		if _, err := transport.RoundTrip(r); err == nil || calls != before+1 {
			t.Fatal("duplicate write reached transport")
		}
	}
}

func TestGroupPanelLookupRejectsOtherChatBotAndNonCard(t *testing.T) {
	message := map[string]any{}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if strings.Contains(r.URL.Path, "tenant_access_token") {
			fmt.Fprint(w, `{"code":0,"tenant_access_token":"fake-lookup-token","expire":7200}`)
			return
		}
		_ = json.NewEncoder(w).Encode(map[string]any{"code": 0, "data": map[string]any{"items": []any{message}}})
	}))
	defer server.Close()
	api := lark.NewClient("group-lookup-sdk-contract", "fake-secret", lark.WithOpenBaseUrl(server.URL), lark.WithLogger(quietLogger{}))
	lookup := groupPanelLookup(api, "synthetic-app", "synthetic-bot")
	origin := p.Origin{Kind: "group", Chat: "group-a"}
	reset := func() {
		message = map[string]any{"message_id": "original-panel", "chat_id": "group-a", "msg_type": "interactive", "sender": map[string]string{"sender_type": "app", "id_type": "app_id", "id": "synthetic-app"}}
	}
	reset()
	if err := lookup(t.Context(), origin, "original-panel"); err != nil {
		t.Fatal("own card rejected", err)
	}
	for _, mutate := range []func(){
		func() { message["chat_id"] = "other-group" }, func() { message["message_id"] = "different-message" }, func() { message["msg_type"] = "text" }, func() { message["deleted"] = true }, func() {
			message["sender"] = map[string]string{"sender_type": "app", "id_type": "app_id", "id": "other-app"}
		}, func() { message["sender"] = map[string]string{"sender_type": "user", "open_bot_id": "synthetic-bot"} },
	} {
		reset()
		mutate()
		if err := lookup(t.Context(), origin, "original-panel"); err == nil {
			t.Fatal("foreign/non-card association accepted")
		}
	}
}
