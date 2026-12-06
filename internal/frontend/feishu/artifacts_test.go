package feishu

import (
	"bytes"
	"context"
	"encoding/json"
	"image"
	"image/color"
	"image/png"
	"io"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jiayuwangcj/harness-bridge-public/internal/artifact"
	"github.com/jiayuwangcj/harness-bridge-public/internal/storage/drivers"
	"github.com/jiayuwangcj/harness-bridge-public/pkg/port"
	p "github.com/jiayuwangcj/harness-bridge-public/pkg/protocol"
)

type artifactClient struct {
	fakeClient
	source        *artifact.Store
	workspace     string
	gateway       *artifact.Gateway
	sourceCalls   atomic.Int64
	sourceOffline bool
	lostPublish   bool
}

func (c *artifactClient) Manage(ctx context.Context, op p.AgentOperation, _ string) (p.AgentResponse, error) {
	if op.Origin != c.task.Request.Origin || op.Target != c.task.Request.Target || op.Workspace != c.task.Request.Workspace || op.Session != c.task.Request.Session {
		return p.AgentResponse{}, p.ErrForbidden
	}
	var result any
	var err error
	if op.Action == "ps" {
		result = []p.Task{c.task}
	} else if op.Action == "session_busy" {
		result = map[string]bool{"busy": false}
	} else if op.Action != "artifacts" && op.Action != "artifact_read" {
		return p.AgentResponse{}, p.ErrUnsupported
	} else {
		c.sourceCalls.Add(1)
		if c.sourceOffline {
			return p.AgentResponse{}, p.ErrUnavailable
		}
		var args struct {
			Task, Artifact string
			Offset         int64
			Retry          bool
		}
		json.Unmarshal(op.Arguments, &args)
		if args.Task != c.task.ID {
			return p.AgentResponse{}, p.ErrForbidden
		}
		if op.Action == "artifacts" {
			var out struct{ Text string }
			json.Unmarshal(c.task.Result.Output, &out)
			if args.Retry {
				result, err = c.source.RetryCapture(ctx, c.task, c.workspace, out.Text)
			} else {
				result, err = c.source.Capture(ctx, c.task, c.workspace, out.Text)
			}
		} else if op.Action == "artifact_read" {
			result, err = c.source.Read(ctx, artifact.Scope(c.task), args.Artifact, args.Offset)
		} else {
			return p.AgentResponse{}, p.ErrUnsupported
		}
	}
	if err != nil {
		return p.AgentResponse{}, err
	}
	raw, _ := json.Marshal(result)
	return p.AgentResponse{Version: p.AgentVersion, Data: raw}, nil
}
func (c *artifactClient) PublishArtifact(ctx context.Context, op p.ArtifactPublication) (p.ArtifactPublicationStatus, error) {
	status, err := c.gateway.Publish(ctx, op, c.task)
	if err == nil && c.lostPublish {
		c.lostPublish = false
		return status, p.ErrUnavailable
	}
	return status, err
}

type artifactTransport struct {
	uploads, sends       int
	delivered            map[string]string
	lostUpload, lostSend bool
	crashUpload          bool
	uploaded             []byte
	kinds                []string
	blockUpload          chan struct{}
	entered              chan struct{}
}

func (s *artifactTransport) Upload(ctx context.Context, ref p.Artifact, r io.Reader, kind string) (string, error) {
	s.uploads++
	data, err := io.ReadAll(r)
	if err != nil {
		return "", err
	}
	s.uploaded = data
	s.kinds = append(s.kinds, kind)
	if s.entered != nil {
		close(s.entered)
		s.entered = nil
	}
	if s.blockUpload != nil {
		select {
		case <-s.blockUpload:
		case <-ctx.Done():
			return "", p.ErrUnavailable
		}
	}
	if s.crashUpload {
		s.crashUpload = false
		panic("simulated process loss after dispatch")
	}
	if s.lostUpload {
		s.lostUpload = false
		return "", p.ErrUnavailable
	}
	return "owned-resource-key", nil
}
func (s *artifactTransport) Send(_ context.Context, task p.Task, ref p.Artifact, key, kind, uuid string) (string, error) {
	s.sends++
	if s.delivered == nil {
		s.delivered = map[string]string{}
	}
	if message := s.delivered[uuid]; message != "" {
		return message, nil
	}
	message := "owned-message"
	s.delivered[uuid] = message
	if s.lostSend {
		s.lostSend = false
		return "", p.ErrUnavailable
	}
	return message, nil
}

func artifactFrontendFixture(t *testing.T) (Config, *artifactClient, *artifactTransport, *Frontend, []byte) {
	t.Helper()
	cfg := configuration(filepath.Join(t.TempDir(), "front"))
	cfg.Artifacts = &ArtifactOptions{Native: true, ExternalLinks: true}
	if err := os.MkdirAll(cfg.StateDir, 0700); err != nil {
		t.Fatal(err)
	}
	var data bytes.Buffer
	img := image.NewRGBA(image.Rect(0, 0, 7, 5))
	img.Set(2, 2, color.RGBA{R: 255, A: 255})
	if err := png.Encode(&data, img); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(cfg.StateDir, "screenshot.png"), data.Bytes(), 0600); err != nil {
		t.Fatal(err)
	}
	db, err := drivers.SQLite(t.Context(), filepath.Join(t.TempDir(), "source.sqlite"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })
	source, err := artifact.Open(t.Context(), db, filepath.Join(t.TempDir(), "snapshots"))
	if err != nil {
		t.Fatal(err)
	}
	db2, err := drivers.SQLite(t.Context(), filepath.Join(t.TempDir(), "gateway.sqlite"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db2.Close() })
	cache, err := artifact.Open(t.Context(), db2, filepath.Join(t.TempDir(), "published"))
	if err != nil {
		t.Fatal(err)
	}
	gateway, err := artifact.NewGateway(t.Context(), cache, bytes.Repeat([]byte{1}, 32), artifact.GatewayConfig{PublicBaseURL: "https://download.example.invalid/hb-artifacts/"})
	if err != nil {
		t.Fatal(err)
	}
	client := &artifactClient{source: source, workspace: cfg.Routes[0].Binding.Path, gateway: gateway}
	sender := &artifactTransport{}
	f, err := Open(t.Context(), cfg, client, func(context.Context, string, string, bool, string) error { return nil })
	if err != nil {
		t.Fatal(err)
	}
	f.artifactSender = sender
	in, err := f.Normalize(event(t, "original-message", "take screenshot"))
	if err != nil {
		t.Fatal(err)
	}
	client.task = p.Task{ID: "artifact-task", Attempt: "artifact-attempt", Request: in.Request, State: p.Succeeded, Result: &p.Result{Output: json.RawMessage(`{"text":"已截图：![截图](screenshot.png)"}`), OutputSource: "model"}}
	return cfg, client, sender, f, data.Bytes()
}
func artifactState(t *testing.T, f *Frontend, task p.Task) (artifactJob, string) {
	t.Helper()
	job, state, err := f.loadArtifactJob(t.Context(), artifactJobID(task))
	if err != nil {
		t.Fatal(err)
	}
	return job, state
}

func TestSmallNativeArtifactsDoNotDelayTextOrPublishRedundantLinks(t *testing.T) {
	_, cl, sender, f, data := artifactFrontendFixture(t)
	defer f.Close()
	replies := 0
	f.reply = func(_ context.Context, to, uuid string, thread bool, raw string) error {
		replies++
		if strings.Contains(raw, "screenshot.png)") || strings.Contains(raw, "![截图]") {
			t.Fatal("sent local image URL")
		}
		return nil
	}
	d := p.Delivery{ID: "artifact-delivery", TaskID: cl.task.ID, Origin: cl.task.Request.Origin, State: p.Succeeded, Result: cl.task.Result}
	before := p.Fingerprint(cl.task)
	if err := f.Deliver(t.Context(), d); err != nil {
		t.Fatal(err)
	}
	if replies != 1 || sender.uploads != 0 || cl.sourceCalls.Load() != 0 {
		t.Fatal("text waited for remote file/SDK")
	}
	if err := f.ArtifactsOnce(t.Context()); err != nil {
		t.Fatal(err)
	}
	job, state := artifactState(t, f, cl.task)
	if state != "done" || sender.uploads != 1 || len(sender.delivered) != 1 || !bytes.Equal(sender.uploaded, data) || sender.kinds[0] != "image" || job.Files[0].URL != "" {
		t.Fatal("missing native image or redundant signed URL", state)
	}
	if p.Fingerprint(cl.task) != before || cl.submissions != 0 {
		t.Fatal("delivery modified or replayed execution")
	}
	if err := f.ArtifactsOnce(t.Context()); err != nil || sender.uploads != 1 || sender.sends != 1 {
		t.Fatal("delivered media repeated", err)
	}
}

func TestArtifactLostResponsesFreshAgentRecoveryNeverReplaysTask(t *testing.T) {
	for _, failure := range []string{"upload", "send", "publication", "restart_upload"} {
		t.Run(failure, func(t *testing.T) {
			cfg, cl, sender, f, data := artifactFrontendFixture(t)
			switch failure {
			case "upload":
				sender.lostUpload = true
			case "send":
				sender.lostSend = true
			case "publication":
				cl.lostPublish = true
			case "restart_upload":
				sender.crashUpload = true
			}
			if _, err := f.queueArtifacts(t.Context(), cl.task); err != nil {
				t.Fatal(err)
			}
			if failure == "publication" {
				job, _ := artifactState(t, f, cl.task)
				job.LinksOnly = true
				if err := f.saveArtifactJob(t.Context(), job, "queued"); err != nil {
					t.Fatal(err)
				}
			}
			func() {
				defer func() {
					if v := recover(); v != nil && failure != "restart_upload" {
						t.Fatal(v)
					}
				}()
				if err := f.ArtifactsOnce(t.Context()); err != nil {
					t.Fatal(err)
				}
			}()
			if err := f.Close(); err != nil {
				t.Fatal(err)
			}
			fresh, err := Open(t.Context(), cfg, cl, func(context.Context, string, string, bool, string) error { return nil })
			if err != nil {
				t.Fatal(err)
			}
			defer fresh.Close()
			fresh.artifactSender = sender
			job, state := artifactState(t, fresh, cl.task)
			if state != "blocked" {
				t.Fatal("uncertain operation not protected", state)
			}
			if failure == "restart_upload" && job.Files[0].Native != "unknown_upload" {
				t.Fatal("restart repeated ambiguous upload")
			}
			calls := cl.sourceCalls.Load()
			cl.sourceOffline = true
			in := Inbound{Request: cl.task.Request}
			if err = fresh.artifactsControl(t.Context(), "fresh-recover", in, []string{"recover", cl.task.ID}); err != nil {
				t.Fatal(err)
			}
			if err = fresh.ArtifactsOnce(t.Context()); err != nil {
				t.Fatal(err)
			}
			job, state = artifactState(t, fresh, cl.task)
			if state != "done" || failure != "publication" && (len(sender.delivered) != 1 || !bytes.Equal(sender.uploaded, data)) || failure == "publication" && (sender.uploads != 0 || job.Files[0].URL == "") || cl.sourceCalls.Load() != calls || cl.submissions != 0 {
				t.Fatal("new caller lost snapshot, replayed model or duplicated send", state)
			}
			if failure == "send" && (sender.uploads != 1 || sender.sends != 2) {
				t.Fatal("lost send did not reuse uploaded key and UUID")
			}
			beforeUploads, beforeSends := sender.uploads, sender.sends
			if err = fresh.artifactsControl(t.Context(), "again", in, []string{"recover", cl.task.ID}); err != nil {
				t.Fatal(err)
			}
			if err = fresh.ArtifactsOnce(t.Context()); err != nil || sender.uploads != beforeUploads || sender.sends != beforeSends {
				t.Fatal("repeat recovery resent delivered artifact", err)
			}
		})
	}
}

func TestArtifactUploadDoesNotBlockNaturalCorrectionOrStatus(t *testing.T) {
	_, cl, sender, f, _ := artifactFrontendFixture(t)
	defer f.Close()
	sender.blockUpload = make(chan struct{})
	sender.entered = make(chan struct{})
	entered := sender.entered
	if _, err := f.queueArtifacts(t.Context(), cl.task); err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() { done <- f.ArtifactsOnce(t.Context()) }()
	select {
	case <-entered:
	case <-time.After(time.Second):
		t.Fatal("upload not entered")
	}
	f.planner = testPlanner(func(context.Context, port.DialogueInput) (port.DialoguePlan, error) {
		return port.DialoguePlan{Calls: []port.DialogueCall{{Name: "artifacts", Argument: "status"}}}, nil
	})
	if err := f.Accept(t.Context(), managementEvent(t, "query-during-upload", "查询刚才的图片状态")); err != nil {
		t.Fatal(err)
	}
	query := make(chan error, 1)
	go func() { query <- f.DialogueOnce(t.Context()) }()
	select {
	case err := <-query:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(time.Second):
		t.Fatal("natural input waited behind upload")
	}
	close(sender.blockUpload)
	if err := <-done; err != nil {
		t.Fatal(err)
	}
}

func TestArtifactRecoveryRejectsForeignScopeAndExpiredUncertainSend(t *testing.T) {
	_, cl, sender, f, _ := artifactFrontendFixture(t)
	defer f.Close()
	sender.lostSend = true
	if _, err := f.queueArtifacts(t.Context(), cl.task); err != nil {
		t.Fatal(err)
	}
	if err := f.ArtifactsOnce(t.Context()); err != nil {
		t.Fatal(err)
	}
	foreign := Inbound{Request: cl.task.Request}
	foreign.Request.Origin.Actor = "foreign"
	receipt := &dialogueReceipt{}
	if err := f.artifactsControl(context.WithValue(t.Context(), dialogueReceiptKey{}, receipt), "foreign", foreign, []string{"recover", cl.task.ID}); err != nil || !receipt.Rejected {
		t.Fatal("foreign recovery accepted", err)
	}
	job, _ := artifactState(t, f, cl.task)
	job.Files[0].FirstAttempt = time.Now().Add(-time.Hour).UnixMilli()
	if err := f.saveArtifactJob(t.Context(), job, "queued"); err != nil {
		t.Fatal(err)
	}
	before := sender.sends
	if err := f.ArtifactsOnce(t.Context()); err != nil {
		t.Fatal(err)
	}
	job, state := artifactState(t, f, cl.task)
	if state != "blocked" || job.Files[0].Native != "unknown_send" || sender.sends != before {
		t.Fatal("uncertain expired message resent")
	}
}

func TestArtifactNaturalRecoveryFindsRecentOriginalOutputAndRevokesLinks(t *testing.T) {
	_, cl, sender, f, _ := artifactFrontendFixture(t)
	defer f.Close()
	in := Inbound{Request: cl.task.Request}
	if err := f.artifactsControl(t.Context(), "recover-latest", in, []string{"recover"}); err != nil {
		t.Fatal(err)
	}
	if err := f.ArtifactsOnce(t.Context()); err != nil {
		t.Fatal(err)
	}
	job, state := artifactState(t, f, cl.task)
	if state != "done" || job.Files[0].URL != "" || len(sender.delivered) != 1 {
		t.Fatal("latest recovery failed", state)
	}
	if err := f.artifactsControl(t.Context(), "refresh-link-internally", in, []string{"link"}); err != nil {
		t.Fatal(err)
	}
	if err := f.ArtifactsOnce(t.Context()); err != nil {
		t.Fatal(err)
	}
	job, state = artifactState(t, f, cl.task)
	if state != "done" || job.Files[0].URL == "" || len(sender.delivered) != 1 {
		t.Fatal("internal link operation lost existing native delivery", state)
	}
	if err := f.artifactsControl(t.Context(), "revoke-latest", in, []string{"revoke"}); err != nil {
		t.Fatal(err)
	}
	if err := f.ArtifactsOnce(t.Context()); err != nil {
		t.Fatal(err)
	}
	job, state = artifactState(t, f, cl.task)
	if state != "revoked" || job.Files[0].URL != "" || len(sender.delivered) != 1 || cl.submissions != 0 {
		t.Fatal("revoke affected task/native attachment")
	}
}
