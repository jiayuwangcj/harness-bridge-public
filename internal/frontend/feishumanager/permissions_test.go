package feishumanager

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	lark "github.com/larksuite/oapi-sdk-go/v3"
)

func TestPermissionCheckUsesEffectiveTenantGrant(t *testing.T) {
	for i, tc := range []struct {
		body            string
		granted, failed bool
	}{
		{`{"code":0,"data":{"scopes":[{"scope_name":"im:message.group_msg","scope_type":"tenant","grant_status":1}]}}`, true, false},
		{`{"code":0,"data":{"scopes":[{"scope_name":"im:message.group_msg","scope_type":"tenant","grant_status":0}]}}`, false, false},
		{`{"code":0,"data":{"scopes":[{"scope_name":"im:message.group_msg","scope_type":"user","grant_status":1}]}}`, false, false},
		{`{"code":0,"data":{"scopes":[]}}`, false, false},
		{`{"code":0,"data":{}}`, false, true},
		{`{"code":99991672,"msg":"private error synthetic"}`, false, true},
	} {
		t.Run(fmt.Sprint(i), func(t *testing.T) {
			s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Content-Type", "application/json")
				if strings.Contains(r.URL.Path, "tenant_access_token") {
					fmt.Fprint(w, `{"code":0,"tenant_access_token":"synthetic-token","expire":7200}`)
					return
				}
				if r.Method != "GET" || r.URL.Path != "/open-apis/application/v6/scopes" || r.Header.Get("Authorization") != "Bearer synthetic-token" {
					t.Error("incorrect grant query")
				}
				fmt.Fprint(w, tc.body)
			}))
			defer s.Close()
			api := lark.NewClient(fmt.Sprintf("cli_permissions_synthetic_%d", i), "fake-secret", lark.WithOpenBaseUrl(s.URL), lark.WithLogger(quiet{}))
			report, err := readBotPermissions(t.Context(), api)
			if (err != nil) != tc.failed || (len(report.Missing) == 0) != tc.granted {
				t.Fatal("incorrect effective grant result", err)
			}
		})
	}
}
