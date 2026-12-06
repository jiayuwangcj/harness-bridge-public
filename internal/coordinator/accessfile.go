package coordinator

import (
	"bytes"
	"context"
	"encoding/json"
	"github.com/jiayuwangcj/harness-bridge-public/internal/privatefile"
	p "github.com/jiayuwangcj/harness-bridge-public/pkg/protocol"
	"io"
)

// AccessBundle is a private, atomic projection of managed frontend credentials
// and exact grants. It contains no platform application secrets.
type AccessBundle struct {
	Version     string `json:"version"`
	Credentials Tokens `json:"credentials"`
	Grants      ACL    `json:"grants"`
}
type FileAccess struct {
	Path        string
	Credentials Tokens
	Grants      ACL
}

func (a FileAccess) read() (AccessBundle, error) {
	var b AccessBundle
	raw, err := privatefile.Read(a.Path)
	if err != nil {
		return b, p.ErrForbidden
	}
	d := json.NewDecoder(bytes.NewReader(raw))
	d.DisallowUnknownFields()
	if d.Decode(&b) != nil || d.Decode(new(any)) != io.EOF || b.Version != "hb.access.v1" {
		return b, p.ErrForbidden
	}
	if len(b.Credentials) > 0 && b.Credentials.Validate() != nil {
		return b, p.ErrForbidden
	}
	// Managed frontends cannot mint node credentials or shadow static accounts.
	for _, c := range b.Credentials {
		if c.Role != "frontend" {
			return b, p.ErrForbidden
		}
		for _, base := range a.Credentials {
			if c.ID == base.ID || c.Token == base.Token {
				return b, p.ErrForbidden
			}
		}
	}
	for _, g := range b.Grants {
		found := false
		for _, c := range b.Credentials {
			if c.ID == g.Subject && g.Origin.Frontend == c.ID {
				found = true
			}
		}
		if !found || g.Origin.Validate() != nil || g.Target.Node == "" || g.Target.Provider == "" || g.Target.Capability == "" || g.Workspace == "" || g.Session == "" || !p.ValidWorkspaces(g.Workspace, g.Workspaces) {
			return b, p.ErrForbidden
		}
	}
	return b, nil
}
func (a FileAccess) Authenticate(ctx context.Context, token string) (p.Principal, error) {
	if who, err := a.Credentials.Authenticate(ctx, token); err == nil {
		return who, nil
	}
	b, err := a.read()
	if err != nil {
		return p.Principal{}, p.ErrForbidden
	}
	return b.Credentials.Authenticate(ctx, token)
}
func (a FileAccess) Authorize(ctx context.Context, who p.Principal, r p.Request) error {
	if a.Grants.Authorize(ctx, who, r) == nil {
		return nil
	}
	b, err := a.read()
	if err != nil {
		return p.ErrForbidden
	}
	return b.Grants.Authorize(ctx, who, r)
}
