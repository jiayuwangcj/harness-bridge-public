package codex

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"

	"github.com/jiayuwangcj/harness-bridge-public/internal/privatefile"
	p "github.com/jiayuwangcj/harness-bridge-public/pkg/protocol"
)

const maxAssetBytes = 20 << 20

type assetPart struct {
	Digest string `json:"digest"`
	Index  int    `json:"index"`
	Parts  int    `json:"parts"`
	Data   string `json:"data"`
	Kind   string `json:"kind"`
	Name   string `json:"name,omitempty"`
}

func (s *Provider) assetDirectory(o p.Origin, session, workspace string) string {
	return filepath.Join(s.config.StateDir, "assets", p.Key(p.Fingerprint(o), session, workspace))
}
func (s *Provider) asset(ctx context.Context, op p.AgentOperation, workspace string) (p.AgentResponse, error) {
	var part assetPart
	d := json.NewDecoder(bytes.NewReader(op.Arguments))
	d.DisallowUnknownFields()
	if d.Decode(&part) != nil || d.Decode(new(any)) != io.EOF || !p.ValidDelegationID(part.Digest) || part.Index < 0 || part.Parts < 1 || part.Parts > 320 || part.Index >= part.Parts || len(part.Data) > 90000 || (part.Kind != "image" && part.Kind != "file") || len(part.Name) > 1024 {
		return p.AgentResponse{}, p.ErrInvalid
	}
	data, e := base64.StdEncoding.DecodeString(part.Data)
	if e != nil || len(data) > 65536 {
		return p.AgentResponse{}, p.ErrInvalid
	}
	directory := s.assetDirectory(op.Origin, op.Session, workspace)
	if os.MkdirAll(directory, 0700) != nil {
		return p.AgentResponse{}, p.ErrUnavailable
	}
	key := p.Key(directory, part.Digest)
	l, _ := s.manageLocks.LoadOrStore("asset:"+key, new(sync.Mutex))
	lock := l.(*sync.Mutex)
	lock.Lock()
	defer lock.Unlock()
	final := filepath.Join(directory, part.Digest+".asset")
	if info, e := os.Stat(final); e == nil && info.Mode().IsRegular() {
		return response(map[string]any{"asset": "hb-asset:" + part.Digest, "complete": true})
	}
	fragment := filepath.Join(directory, part.Digest+"."+stringID(part.Index)+".part")
	if old, e := os.ReadFile(fragment); e == nil {
		if sha256.Sum256(old) != sha256.Sum256(data) {
			return p.AgentResponse{}, p.ErrConflict
		}
	} else {
		if !os.IsNotExist(e) || privatefile.Write(fragment, data) != nil {
			return p.AgentResponse{}, p.ErrUnavailable
		}
	}
	if part.Index != part.Parts-1 {
		return response(map[string]any{"part": part.Index, "complete": false})
	}
	var content []byte
	for i := 0; i < part.Parts; i++ {
		raw, e := os.ReadFile(filepath.Join(directory, part.Digest+"."+stringID(i)+".part"))
		if e != nil {
			return p.AgentResponse{}, p.ErrConflict
		}
		if len(content)+len(raw) > maxAssetBytes {
			return p.AgentResponse{}, p.ErrInvalid
		}
		content = append(content, raw...)
	}
	digest := sha256.Sum256(content)
	if hex.EncodeToString(digest[:]) != part.Digest {
		return p.AgentResponse{}, p.ErrConflict
	}
	if part.Kind == "image" {
		switch http.DetectContentType(content) {
		case "image/png", "image/jpeg", "image/webp":
		default:
			return p.AgentResponse{}, p.ErrUnsupported
		}
	}
	if privatefile.Write(final, content) != nil {
		return p.AgentResponse{}, p.ErrUnavailable
	}
	for i := 0; i < part.Parts; i++ {
		_ = os.Remove(filepath.Join(directory, part.Digest+"."+stringID(i)+".part"))
	}
	return response(map[string]any{"asset": "hb-asset:" + part.Digest, "complete": true})
}
func stringID(i int) string { return strconv.Itoa(i) }
func (s *Provider) resolveAsset(o p.Origin, logical, workspace, ref string) (string, error) {
	digest := strings.TrimPrefix(ref, "hb-asset:")
	if digest == ref || !p.ValidDelegationID(digest) {
		return "", p.ErrInvalid
	}
	path := filepath.Join(s.assetDirectory(o, logical, workspace), digest+".asset")
	info, e := os.Lstat(path)
	if e != nil || !info.Mode().IsRegular() || info.Size() > maxAssetBytes || info.Mode().Perm()&0077 != 0 {
		return "", p.ErrForbidden
	}
	return path, nil
}
