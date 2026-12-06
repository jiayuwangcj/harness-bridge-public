package feishu

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"
	"sync/atomic"
	"time"

	"github.com/jiayuwangcj/harness-bridge-public/pkg/port"
	p "github.com/jiayuwangcj/harness-bridge-public/pkg/protocol"
	larkcore "github.com/larksuite/oapi-sdk-go/v3/core"
	im "github.com/larksuite/oapi-sdk-go/v3/service/im/v1"
)

type sdkUploadImage func(context.Context, *im.CreateImageReq, ...larkcore.RequestOptionFunc) (*im.CreateImageResp, error)
type sdkUploadFile func(context.Context, *im.CreateFileReq, ...larkcore.RequestOptionFunc) (*im.CreateFileResp, error)
type artifactSender struct {
	image sdkUploadImage
	file  sdkUploadFile
	send  sdkReply
}

type artifactAttemptKey struct{}
type artifactRoundTripper struct{ base http.RoundTripper }

func (t artifactRoundTripper) RoundTrip(r *http.Request) (*http.Response, error) {
	path := r.URL.Path
	if count, ok := r.Context().Value(artifactAttemptKey{}).(*atomic.Int32); ok && r.Method == http.MethodPost && (path == "/open-apis/im/v1/images" || path == "/open-apis/im/v1/files" || strings.HasSuffix(path, "/reply")) {
		if count.Add(1) > 1 {
			return nil, p.ErrUnavailable
		}
		r = r.Clone(r.Context())
		r.GetBody = nil
	}
	return t.base.RoundTrip(r)
}

func (s artifactSender) Upload(ctx context.Context, ref p.Artifact, reader io.Reader, kind string) (string, error) {
	if ref.Validate() != nil {
		return "", &port.ArtifactRejected{Code: "invalid_artifact"}
	}
	ctx, cancel := context.WithTimeout(ctx, 90*time.Second)
	defer cancel()
	ctx = context.WithValue(ctx, artifactAttemptKey{}, new(atomic.Int32))
	if kind == "image" {
		resp, err := s.image(ctx, im.NewCreateImageReqBuilder().Body(im.NewCreateImageReqBodyBuilder().ImageType("message").Image(reader).Build()).Build())
		if err != nil {
			return "", p.ErrUnavailable
		}
		if resp != nil && !resp.Success() {
			return "", &port.ArtifactRejected{Code: fmt.Sprintf("feishu_upload_%d", resp.Code)}
		}
		if resp == nil || resp.Data == nil || value(resp.Data.ImageKey) == "" {
			return "", p.ErrUnavailable
		}
		return value(resp.Data.ImageKey), nil
	}
	if kind != "file" {
		return "", &port.ArtifactRejected{Code: "invalid_artifact_kind"}
	}
	resp, err := s.file(ctx, im.NewCreateFileReqBuilder().Body(im.NewCreateFileReqBodyBuilder().FileType("stream").FileName(ref.Name).File(reader).Build()).Build())
	if err != nil {
		return "", p.ErrUnavailable
	}
	if resp != nil && !resp.Success() {
		return "", &port.ArtifactRejected{Code: fmt.Sprintf("feishu_upload_%d", resp.Code)}
	}
	if resp == nil || resp.Data == nil || value(resp.Data.FileKey) == "" {
		return "", p.ErrUnavailable
	}
	return value(resp.Data.FileKey), nil
}

func (s artifactSender) Send(ctx context.Context, task p.Task, ref p.Artifact, key, kind, uuid string) (string, error) {
	if ref.Validate() != nil || key == "" || task.Request.RequestID == "" || len(uuid) != 32 || kind != "image" && kind != "file" {
		return "", &port.ArtifactRejected{Code: "invalid_artifact_target"}
	}
	field := "file_key"
	if kind == "image" {
		field = "image_key"
	}
	content, _ := json.Marshal(map[string]string{field: key})
	body := im.NewReplyMessageReqBodyBuilder().MsgType(kind).Content(string(content)).Uuid(uuid).ReplyInThread(task.Request.Origin.Thread != "").Build()
	ctx, cancel := context.WithTimeout(ctx, 20*time.Second)
	defer cancel()
	ctx = context.WithValue(ctx, artifactAttemptKey{}, new(atomic.Int32))
	resp, err := s.send(ctx, im.NewReplyMessageReqBuilder().MessageId(task.Request.RequestID).Body(body).Build())
	if err != nil {
		return "", p.ErrUnavailable
	}
	if resp != nil && !resp.Success() {
		return "", &port.ArtifactRejected{Code: fmt.Sprintf("feishu_send_%d", resp.Code)}
	}
	if resp == nil || resp.Data == nil || value(resp.Data.MessageId) == "" {
		return "", p.ErrUnavailable
	}
	return value(resp.Data.MessageId), nil
}
