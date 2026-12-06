package feishu

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	p "github.com/jiayuwangcj/harness-bridge-public/pkg/protocol"
	lark "github.com/larksuite/oapi-sdk-go/v3"
)

func TestArtifactPinnedSDKUploadsMultipartAndRepliesWithOwnedKeys(t *testing.T) {
	imageUploads, fileUploads, replies := 0, 0, 0
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if strings.Contains(r.URL.Path, "tenant_access_token") {
			io.WriteString(w, `{"code":0,"tenant_access_token":"synthetic-token","expire":7200}`)
			return
		}
		if r.Header.Get("Authorization") != "Bearer synthetic-token" {
			t.Error("wrong app authorization")
			w.WriteHeader(403)
			return
		}
		switch r.URL.Path {
		case "/open-apis/im/v1/images":
			imageUploads++
			if err := r.ParseMultipartForm(1 << 20); err != nil {
				t.Error(err)
			}
			if r.FormValue("image_type") != "message" {
				t.Error("wrong image purpose")
			}
			file, _, err := r.FormFile("image")
			if err != nil {
				t.Error(err)
			} else {
				defer file.Close()
				raw, _ := io.ReadAll(file)
				if string(raw) != "image bytes" {
					t.Error("image body changed")
				}
			}
			io.WriteString(w, `{"code":0,"data":{"image_key":"owned-image"}}`)
		case "/open-apis/im/v1/files":
			fileUploads++
			if err := r.ParseMultipartForm(1 << 20); err != nil {
				t.Error(err)
			}
			if r.FormValue("file_type") != "stream" || r.FormValue("file_name") != "report.txt" {
				t.Error("wrong file metadata")
			}
			io.WriteString(w, `{"code":0,"data":{"file_key":"owned-file"}}`)
		case "/open-apis/im/v1/messages/original/reply":
			replies++
			var body struct {
				MsgType, Content, Uuid string
				ReplyInThread          bool `json:"reply_in_thread"`
			}
			var raw map[string]json.RawMessage
			json.NewDecoder(r.Body).Decode(&raw)
			json.Unmarshal(raw["msg_type"], &body.MsgType)
			json.Unmarshal(raw["content"], &body.Content)
			json.Unmarshal(raw["uuid"], &body.Uuid)
			json.Unmarshal(raw["reply_in_thread"], &body.ReplyInThread)
			if body.MsgType != "image" && body.MsgType != "file" || len(body.Uuid) != 32 || !body.ReplyInThread {
				t.Error("reply lost native type/UUID/thread")
			}
			if !strings.Contains(body.Content, "owned-") {
				t.Error("sent local path instead of key")
			}
			io.WriteString(w, `{"code":0,"data":{"message_id":"sent-message"}}`)
		default:
			t.Error("unexpected SDK path", r.URL.Path)
			w.WriteHeader(404)
		}
	}))
	defer server.Close()
	api := lark.NewClient("artifact-sdk-contract", "synthetic-secret", lark.WithOpenBaseUrl(server.URL), lark.WithHttpClient(&http.Client{Transport: artifactRoundTripper{base: http.DefaultTransport}, Timeout: time.Second}), lark.WithLogger(quietLogger{}))
	sender := artifactSender{image: api.Im.Image.Create, file: api.Im.File.Create, send: api.Im.Message.Reply}
	ref := p.Artifact{Version: p.ArtifactVersion, ID: p.Key("sdk-image"), SHA256: p.Key("digest"), Name: "report.txt", MediaType: "image/png", Size: 11}
	task := p.Task{Request: p.Request{RequestID: "original", Origin: p.Origin{Thread: "topic"}}}
	for _, kind := range []string{"image", "file"} {
		key, err := sender.Upload(t.Context(), ref, bytes.NewBufferString("image bytes"), kind)
		if err != nil {
			t.Fatal(err)
		}
		if _, err = sender.Send(t.Context(), task, ref, key, kind, strings.Repeat("a", 32)); err != nil {
			t.Fatal(err)
		}
	}
	if imageUploads != 1 || fileUploads != 1 || replies != 2 {
		t.Fatal("unexpected SDK attempts", imageUploads, fileUploads, replies)
	}
}

type artifactRoundTripFunc func(*http.Request) (*http.Response, error)

func (f artifactRoundTripFunc) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

func TestArtifactTransportBlocksInternalSDKSideEffectRetry(t *testing.T) {
	calls := 0
	transport := artifactRoundTripper{base: artifactRoundTripFunc(func(r *http.Request) (*http.Response, error) {
		calls++
		return &http.Response{StatusCode: 200, Body: io.NopCloser(strings.NewReader("ok")), Header: http.Header{}}, nil
	})}
	ctx := context.WithValue(t.Context(), artifactAttemptKey{}, new(atomic.Int32))
	for i := range 2 {
		r, _ := http.NewRequestWithContext(ctx, "POST", "https://api.invalid/open-apis/im/v1/images", bytes.NewBufferString("bytes"))
		response, err := transport.RoundTrip(r)
		if response != nil {
			response.Body.Close()
		}
		if i == 0 && err != nil || i == 1 && err == nil {
			t.Fatal("incorrect retry classification", err)
		}
	}
	if calls != 1 {
		t.Fatal("uncertain SDK write retried")
	}
}
