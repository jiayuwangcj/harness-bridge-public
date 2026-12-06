// Package feishumanager adapts the pinned official CLI v1.0.99 registration
// contract to the generic bot manager. It never runs unrestricted CLI commands.
package feishumanager

import (
	"bytes"
	"compress/gzip"
	"context"
	"encoding/base64"
	"encoding/json"
	"github.com/jiayuwangcj/harness-bridge-public/pkg/port"
	p "github.com/jiayuwangcj/harness-bridge-public/pkg/protocol"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"
)

type provisioner struct {
	http     *http.Client
	endpoint string
}
type registrationResponse struct {
	DeviceCode   string `json:"device_code"`
	UserCode     string `json:"user_code"`
	ExpireIn     int    `json:"expire_in"`
	ExpiresIn    int    `json:"expires_in"`
	Interval     int    `json:"interval"`
	Error        string `json:"error"`
	ClientID     string `json:"client_id"`
	ClientSecret string `json:"client_secret"`
	UserInfo     struct {
		TenantBrand string `json:"tenant_brand"`
	} `json:"user_info"`
}

func (n *provisioner) request(ctx context.Context, form url.Values) (registrationResponse, error) {
	var data registrationResponse
	r, err := http.NewRequestWithContext(ctx, "POST", n.endpoint, strings.NewReader(form.Encode()))
	if err != nil {
		return data, p.ErrUnavailable
	}
	r.GetBody = nil
	r.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	resp, err := n.http.Do(r)
	if err != nil {
		return data, p.ErrUnavailable
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(io.LimitReader(resp.Body, 65537))
	if err != nil || len(body) > 65536 || json.Unmarshal(body, &data) != nil || resp.StatusCode >= 300 && data.Error == "" {
		return registrationResponse{}, p.ErrUnavailable
	}
	return data, nil
}
func (n *provisioner) Begin(ctx context.Context) (port.EnrollmentChallenge, error) {
	return n.begin(ctx, "")
}

// The official Node SDK v1.76.0 carries addons in the confirmation URL,
// not in the registration POST. Keep the default template and add one scope.
func registrationURL(code, app string) (string, error) {
	raw := []byte(`{"scopes":{"tenant":["im:message.group_msg"]}}`)
	var compressed bytes.Buffer
	z := gzip.NewWriter(&compressed)
	if _, err := z.Write(raw); err != nil {
		return "", p.ErrUnavailable
	}
	if err := z.Close(); err != nil {
		return "", p.ErrUnavailable
	}
	u := url.URL{Scheme: "https", Host: "open.feishu.cn", Path: "/page/cli"}
	query := url.Values{"user_code": {code}, "from": {"sdk"}, "source": {"node-sdk/harness-bridge"}, "tp": {"sdk"}, "addons": {base64.RawURLEncoding.EncodeToString(compressed.Bytes())}}
	if app == "" {
		query.Set("createOnly", "true")
	} else {
		query.Set("clientID", app)
	}
	u.RawQuery = query.Encode()
	return u.String(), nil
}

func (n *provisioner) BeginAuthorization(ctx context.Context, credentials port.BotCredentials) (port.EnrollmentChallenge, error) {
	if !strings.HasPrefix(credentials.App, "cli_") || !p.ValidPeerID(credentials.App) {
		return port.EnrollmentChallenge{}, p.ErrInvalid
	}
	return n.begin(ctx, credentials.App)
}

func (n *provisioner) begin(ctx context.Context, app string) (port.EnrollmentChallenge, error) {
	data, err := n.request(ctx, url.Values{"action": {"begin"}, "archetype": {"PersonalAgent"}, "auth_method": {"client_secret"}, "request_user_info": {"open_id tenant_brand"}})
	if err != nil || data.Error != "" || data.DeviceCode == "" || data.UserCode == "" {
		return port.EnrollmentChallenge{}, p.ErrUnavailable
	}
	expires := data.ExpireIn
	if expires <= 0 {
		expires = data.ExpiresIn
	}
	if expires <= 0 {
		expires = 600
	}
	interval := data.Interval
	if interval <= 0 {
		interval = 5
	}
	interval = min(interval, 60)
	if expires > 86400 {
		return port.EnrollmentChallenge{}, p.ErrUnavailable
	}
	// The pinned CLI builds this host/path itself. Never trust a response URL
	// as a credential transport destination, nor follow registration redirects.
	link, err := registrationURL(data.UserCode, app)
	if err != nil {
		return port.EnrollmentChallenge{}, err
	}
	return port.EnrollmentChallenge{Code: data.DeviceCode, URL: link, Expires: time.Now().Add(time.Duration(expires) * time.Second), Interval: interval}, nil
}
func (n *provisioner) Poll(ctx context.Context, challenge port.EnrollmentChallenge) (port.EnrollmentPoll, error) {
	data, err := n.request(ctx, url.Values{"action": {"poll"}, "device_code": {challenge.Code}})
	if err != nil {
		return port.EnrollmentPoll{}, err
	}
	// v1 supports Feishu only. Do not send a device code or credentials to a
	// discovered foreign brand/domain without a registered connector for it.
	if data.UserInfo.TenantBrand != "" && !strings.EqualFold(data.UserInfo.TenantBrand, "feishu") {
		return port.EnrollmentPoll{State: "unsupported"}, nil
	}
	switch data.Error {
	case "":
		if data.ClientID != "" && data.ClientSecret != "" {
			return port.EnrollmentPoll{State: "authorized", Credentials: port.BotCredentials{App: data.ClientID, Secret: data.ClientSecret}}, nil
		}
		return port.EnrollmentPoll{State: "pending"}, nil
	case "authorization_pending":
		return port.EnrollmentPoll{State: "pending"}, nil
	case "slow_down":
		return port.EnrollmentPoll{State: "slow_down"}, nil
	case "access_denied":
		return port.EnrollmentPoll{State: "denied"}, nil
	case "expired_token", "invalid_grant":
		return port.EnrollmentPoll{State: "expired"}, nil
	default:
		return port.EnrollmentPoll{}, p.ErrUnavailable
	}
}
