// Package balance contains account adapters independent of harness execution.
package balance

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/jiayuwangcj/harness-bridge-public/internal/privatefile"
	p "github.com/jiayuwangcj/harness-bridge-public/pkg/protocol"
)

// DeepSeekBase only accepts the official model endpoints. A model's name alone
// cannot establish which provider owns its key or bills its requests.
func DeepSeekBase(base string) bool {
	u, err := url.Parse(base)
	return err == nil && u.Scheme == "https" && u.Host == "api.deepseek.com" && u.User == nil && u.RawQuery == "" && u.Fragment == "" && (u.Path == "" || u.Path == "/" || u.Path == "/v1" || u.Path == "/v1/" || u.Path == "/anthropic" || u.Path == "/anthropic/")
}

type DeepSeek struct {
	KeyFile string
	// Transport is injectable for isolated tests; production uses the normal
	// transport (including the deployment's outbound proxy configuration).
	Transport http.RoundTripper
}

func (d *DeepSeek) ReadBalance(ctx context.Context) p.AccountBalance {
	b := p.AccountBalance{Provider: "deepseek", Status: "unavailable", CheckedAt: time.Now().UTC()}
	ctx, cancel := context.WithTimeout(ctx, 1500*time.Millisecond)
	defer cancel()
	key, err := privatefile.Read(d.KeyFile)
	if err != nil || strings.TrimSpace(string(key)) == "" {
		return b
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, "https://api.deepseek.com/user/balance", nil)
	if err != nil {
		return b
	}
	req.Header.Set("Authorization", "Bearer "+strings.TrimSpace(string(key)))
	req.Header.Set("Accept", "application/json")
	client := &http.Client{Transport: d.Transport, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	resp, err := client.Do(req)
	if err != nil {
		return b // Never return URL, key or upstream error body to a chat/log.
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return b
	}
	raw, err := io.ReadAll(io.LimitReader(resp.Body, (64<<10)+1))
	if err != nil || len(raw) > 64<<10 {
		return b
	}
	var native struct {
		Available *bool           `json:"is_available"`
		Balances  []p.BalanceInfo `json:"balance_infos"`
	}
	dec := json.NewDecoder(bytes.NewReader(raw))
	if dec.Decode(&native) != nil || dec.Decode(new(any)) != io.EOF {
		return b
	}
	current := p.AccountBalance{Provider: b.Provider, Status: "available", CheckedAt: time.Now().UTC(), IsAvailable: native.Available, Balances: native.Balances}
	if current.Validate() != nil {
		return b
	}
	return current
}
