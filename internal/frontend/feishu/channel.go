package feishu

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"os"
	"os/exec"
	"time"

	p "github.com/jiayuwangcj/harness-bridge-public/pkg/protocol"
	channel "github.com/larksuite/channel-sdk-go"
)

type identityRequest struct{ AppID, Secret, Expected string }

// CheckChannelIdentity runs only in the isolated identity helper. Channel v0.1.0
// logs identity fields via a hard-coded stdout logger despite WithLogger; the
// helper's stdout is redirected before constructing the SDK. Only a boolean
// verification result leaves the helper. No credentials appear in argv/env.
func CheckChannelIdentity(ctx context.Context, in io.Reader, out io.Writer) error {
	raw, e := io.ReadAll(io.LimitReader(in, 16385))
	if e != nil || len(raw) > 16384 {
		return p.ErrInvalid
	}
	var r identityRequest
	if json.Unmarshal(raw, &r) != nil || r.AppID == "" || r.Secret == "" || r.Expected == "" {
		return p.ErrInvalid
	}
	ch, e := channel.New(r.AppID, r.Secret, channel.WithLogger(quietLogger{}), channel.WithReqTimeout(10*time.Second))
	if e != nil {
		return p.ErrUnavailable
	}
	identity := ch.GetBotIdentity(ctx)
	ok := identity != nil && identity.OpenID == r.Expected && identity.ActivateStatus == 2
	return json.NewEncoder(out).Encode(map[string]bool{"verified": ok})
}
func verifyChannelIdentity(ctx context.Context, c Config, secret string) error {
	binary, e := os.Executable()
	if e != nil {
		return p.ErrUnavailable
	}
	ctx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, binary, "-internal-feishu-identity")
	cmd.Env = []string{"PATH=" + os.Getenv("PATH"), "LANG=C.UTF-8"}
	raw, _ := json.Marshal(identityRequest{c.AppID, secret, c.BotOpenID})
	cmd.Stdin = bytes.NewReader(raw)
	var out bytes.Buffer
	cmd.Stdout = &out
	cmd.Stderr = io.Discard
	if cmd.Run() != nil {
		return p.ErrUnavailable
	}
	var result struct {
		Verified bool `json:"verified"`
	}
	if json.Unmarshal(out.Bytes(), &result) != nil || !result.Verified {
		return p.ErrForbidden
	}
	return nil
}
