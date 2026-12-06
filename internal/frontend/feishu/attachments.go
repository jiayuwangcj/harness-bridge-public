package feishu

import (
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"github.com/jiayuwangcj/harness-bridge-public/pkg/port"
	p "github.com/jiayuwangcj/harness-bridge-public/pkg/protocol"
	larkcore "github.com/larksuite/oapi-sdk-go/v3/core"
	im "github.com/larksuite/oapi-sdk-go/v3/service/im/v1"
	"io"
)

type Resource struct {
	Key  string `json:"key"`
	Kind string `json:"kind"`
	Name string `json:"name,omitempty"`
}
type ResourceLoader func(context.Context, string, Resource) ([]byte, error)
type sdkResource func(context.Context, *im.GetMessageResourceReq, ...larkcore.RequestOptionFunc) (*im.GetMessageResourceResp, error)

func resourceLoader(get sdkResource) ResourceLoader {
	return func(ctx context.Context, message string, r Resource) ([]byte, error) {
		resp, e := get(ctx, im.NewGetMessageResourceReqBuilder().MessageId(message).FileKey(r.Key).Type(r.Kind).Build())
		if e != nil {
			return nil, p.ErrUnavailable
		}
		if resp == nil || !resp.Success() || resp.File == nil {
			return nil, p.ErrForbidden
		}
		raw, e := io.ReadAll(io.LimitReader(resp.File, 20<<20+1))
		if e != nil {
			return nil, p.ErrUnavailable
		}
		if len(raw) > 20<<20 {
			return nil, p.ErrInvalid
		}
		return raw, nil
	}
}
func (f *Frontend) prepareResources(ctx context.Context, id string, in *Inbound) error {
	if len(in.Resources) == 0 {
		return nil
	}
	if f.resources == nil {
		return p.ErrUnsupported
	}
	if len(in.Resources) > 8 {
		return p.ErrInvalid
	}
	manager, ok := f.client.(port.AgentManager)
	if !ok {
		return p.ErrUnsupported
	}
	var images, files []string
	for n, r := range in.Resources {
		raw, e := f.resources(ctx, in.Message, r)
		if e != nil {
			return e
		}
		digest := sha256.Sum256(raw)
		hash := hex.EncodeToString(digest[:])
		parts := max(1, (len(raw)+65535)/65536)
		var ref string
		for i := 0; i < parts; i++ {
			begin, end := min(i*65536, len(raw)), min((i+1)*65536, len(raw))
			args, _ := json.Marshal(map[string]any{"digest": hash, "index": i, "parts": parts, "data": base64.StdEncoding.EncodeToString(raw[begin:end]), "kind": r.Kind, "name": r.Name})
			result, e := manager.Manage(ctx, p.AgentOperation{Version: p.AgentVersion, ID: p.Key("feishu-asset", id, fmt.Sprint(n), fmt.Sprint(i)), Origin: in.Request.Origin, Target: in.Request.Target, Workspace: in.Request.Workspace, WorkspacePath: in.Request.WorkspacePath, Session: in.Request.Session, Action: "asset", Arguments: args}, "")
			if e != nil {
				return e
			}
			var value struct {
				Asset    string `json:"asset"`
				Complete bool   `json:"complete"`
			}
			if json.Unmarshal(result.Data, &value) != nil {
				return p.ErrUnavailable
			}
			if value.Complete {
				ref = value.Asset
				break
			}
		}
		if ref != "hb-asset:"+hash {
			return p.ErrUnavailable
		}
		if r.Kind == "image" {
			images = append(images, ref)
		} else {
			files = append(files, ref)
		}
	}
	input := map[string]any{"text": in.Text}
	if len(images) > 0 {
		input["images"] = images
	}
	if len(files) > 0 {
		input["files"] = files
	}
	in.Request.Input, _ = json.Marshal(input)
	return nil
}
