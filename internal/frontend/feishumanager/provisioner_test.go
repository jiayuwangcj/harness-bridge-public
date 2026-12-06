package feishumanager

import (
	"compress/gzip"
	"context"
	"encoding/base64"
	"encoding/json"
	"github.com/jiayuwangcj/harness-bridge-public/pkg/port"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
	"time"
)

func TestPinnedRegistrationContract(t *testing.T) {
	polls := 0
	s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != "POST" || r.Header.Get("Content-Type") != "application/x-www-form-urlencoded" {
			t.Error("incorrect contract")
		}
		_ = r.ParseForm()
		switch r.Form.Get("action") {
		case "begin":
			if r.Form.Get("archetype") != "PersonalAgent" || r.Form.Get("auth_method") != "client_secret" || r.Form.Get("request_user_info") != "open_id tenant_brand" {
				t.Error("begin contract differs from pinned CLI")
			}
			_ = json.NewEncoder(w).Encode(map[string]any{"device_code": "device-synthetic", "user_code": "code &synthetic", "expire_in": 600, "interval": 5, "verification_uri_complete": "https://untrusted.invalid"})
		case "poll":
			if r.Form.Get("device_code") != "device-synthetic" {
				t.Error("changed ceremony")
			}
			polls++
			if polls == 1 {
				w.WriteHeader(400)
				w.Write([]byte(`{"error":"authorization_pending"}`))
			} else {
				w.Write([]byte(`{"client_id":"child-app-synthetic","client_secret":"private-secret-synthetic","user_info":{"tenant_brand":"feishu"}}`))
			}
		default:
			t.Error("unexpected action")
		}
	}))
	defer s.Close()
	n := &provisioner{http: s.Client(), endpoint: s.URL}
	ch, err := n.Begin(context.Background())
	if err != nil || ch.Code != "device-synthetic" || ch.Interval != 5 || time.Until(ch.Expires) < 9*time.Minute {
		t.Fatal("begin parsing", err)
	}
	u, _ := url.Parse(ch.URL)
	if u.Host != "open.feishu.cn" || u.Path != "/page/cli" || u.Query().Get("user_code") != "code &synthetic" {
		t.Fatal("trusted verification URL not constructed")
	}
	assertAddons(t, ch.URL, "")
	result, err := n.Poll(context.Background(), ch)
	if err != nil || result.State != "pending" {
		t.Fatal("pending", err)
	}
	result, err = n.Poll(context.Background(), ch)
	if err != nil || result.State != "authorized" || result.Credentials.App != "child-app-synthetic" {
		t.Fatal("credential result", err)
	}
}

func assertAddons(t *testing.T, link, app string) {
	t.Helper()
	u, err := url.Parse(link)
	if err != nil || u.Host != "open.feishu.cn" || u.Path != "/page/cli" {
		t.Fatal("untrusted confirmation URL")
	}
	q := u.Query()
	if q.Get("clientID") != app || (app == "") != (q.Get("createOnly") == "true") {
		t.Fatal("update and create modes confused")
	}
	raw, err := base64.RawURLEncoding.DecodeString(q.Get("addons"))
	if err != nil {
		t.Fatal(err)
	}
	z, err := gzip.NewReader(strings.NewReader(string(raw)))
	if err != nil {
		t.Fatal(err)
	}
	defer z.Close()
	data, err := io.ReadAll(z)
	if err != nil || string(data) != `{"scopes":{"tenant":["im:message.group_msg"]}}` {
		t.Fatal("not the official additive tenant scope payload")
	}
	if strings.Contains(link, "secret") {
		t.Fatal("credential in confirmation link")
	}
}

func TestExistingAppMobileAuthorizationContract(t *testing.T) {
	calls := 0
	s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls++
		_ = r.ParseForm()
		if r.Form.Get("action") != "begin" || r.Form.Has("scope") || r.Form.Has("client_secret") || r.Form.Has("addons") {
			t.Error("permissions or credentials sent to wrong contract")
		}
		io.WriteString(w, `{"device_code":"synthetic-device","user_code":"synthetic-code","expire_in":600,"interval":5}`)
	}))
	defer s.Close()
	n := &provisioner{http: s.Client(), endpoint: s.URL}
	ch, err := n.BeginAuthorization(t.Context(), port.BotCredentials{App: "cli_synthetic", Secret: "private-secret-synthetic"})
	if err != nil {
		t.Fatal(err)
	}
	assertAddons(t, ch.URL, "cli_synthetic")
	for _, app := range []string{"", "not-an-app", "cli_bad&createOnly=true", "cli_bad/path"} {
		if _, err := n.BeginAuthorization(t.Context(), port.BotCredentials{App: app}); err == nil {
			t.Fatal("invalid app accepted")
		}
	}
	if calls != 1 {
		t.Fatal("invalid app reached platform")
	}
}
func TestRegistrationTerminalStatesAndIncompleteCredentials(t *testing.T) {
	for _, test := range []struct{ body, state string }{{`{"error":"slow_down"}`, "slow_down"}, {`{"error":"access_denied"}`, "denied"}, {`{"error":"expired_token"}`, "expired"}, {`{"client_id":"incomplete-synthetic"}`, "pending"}, {`{"user_info":{"tenant_brand":"lark"},"error":"authorization_pending"}`, "unsupported"}} {
		t.Run(test.state, func(t *testing.T) {
			s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { w.Write([]byte(test.body)) }))
			defer s.Close()
			n := &provisioner{http: s.Client(), endpoint: s.URL}
			result, err := n.Poll(context.Background(), port.EnrollmentChallenge{Code: "synthetic"})
			if err != nil || result.State != test.state {
				t.Fatal("state", err)
			}
		})
	}
}
