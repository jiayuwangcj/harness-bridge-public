package artifact

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jiayuwangcj/harness-bridge-public/internal/storage/drivers"
	p "github.com/jiayuwangcj/harness-bridge-public/pkg/protocol"
	"golang.org/x/sys/unix"
)

func artifactFixture(t *testing.T) (*Store, p.Task, string) {
	t.Helper()
	dir := t.TempDir()
	db, err := drivers.SQLite(t.Context(), filepath.Join(dir, "state.sqlite"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })
	store, err := Open(t.Context(), db, filepath.Join(dir, "blobs"))
	if err != nil {
		t.Fatal(err)
	}
	task := p.Task{ID: "synthetic-task", Attempt: "synthetic-attempt", State: p.Succeeded, Request: p.Request{Origin: p.Origin{Frontend: "front", Platform: "feishu", App: "app", Tenant: "tenant", Kind: "p2p", Chat: "chat", Actor: "actor"}, Target: p.Target{Node: "node", Provider: "harness", Capability: "agent.v1"}, Workspace: "project", WorkspacePath: dir, Session: "session"}}
	return store, task, dir
}
func reference(data []byte) p.Artifact {
	h := sha256.Sum256(data)
	return p.Artifact{Version: p.ArtifactVersion, ID: p.Key("synthetic-ref"), Name: "result.txt", MediaType: "text/plain; charset=utf-8", Size: int64(len(data)), SHA256: hex.EncodeToString(h[:])}
}

func TestCaptureReferencesOnlyWithinWorkspaceAndFreezesOriginalBytes(t *testing.T) {
	if HasLocalLinks("[source](/project/main.go:12) `![code](local.png)`") {
		t.Fatal("source/code references treated as downloads")
	}
	s, task, dir := artifactFixture(t)
	data := []byte("original output\n中文")
	if err := os.WriteFile(filepath.Join(dir, "result.txt"), data, 0600); err != nil {
		t.Fatal(err)
	}
	text := "[report](result.txt)\n`[code](result.txt)`\n```md\n[code](result.txt)\n```\n[site](https://example.invalid/a.png)"
	m, err := s.Capture(t.Context(), task, dir, text)
	if err != nil || len(m.Artifacts) != 1 || len(m.Issues) != 0 {
		t.Fatal("capture", m.Issues, err)
	}
	if !strings.Contains(m.Text, "hb-artifact:") || !strings.Contains(m.Text, "`[code](result.txt)`") || !strings.Contains(m.Text, "[site](https://example.invalid/a.png)") {
		t.Fatal("code or remote link changed")
	}
	if err = os.WriteFile(filepath.Join(dir, "result.txt"), []byte("changed after task"), 0600); err != nil {
		t.Fatal(err)
	}
	if err = os.Remove(filepath.Join(dir, "result.txt")); err != nil {
		t.Fatal(err)
	}
	fresh, err := Open(t.Context(), s.db, s.root)
	if err != nil {
		t.Fatal(err)
	}
	retry, err := fresh.Capture(t.Context(), task, dir, "different model text")
	if err != nil || retry.Text != m.Text {
		t.Fatal("manifest not immutable", err)
	}
	page, err := fresh.Read(t.Context(), Scope(task), m.Artifacts[0].ID, 0)
	if err != nil || !bytes.Equal(page.Data, data) {
		t.Fatal("snapshot depended on source", err)
	}
	for _, change := range []string{"actor", "app", "frontend", "thread", "session", "target", "path", "attempt"} {
		t.Run(change, func(t *testing.T) {
			other := task
			switch change {
			case "actor":
				other.Request.Origin.Actor = "foreign"
			case "app":
				other.Request.Origin.App = "foreign"
			case "frontend":
				other.Request.Origin.Frontend = "foreign"
			case "thread":
				other.Request.Origin.Thread = "foreign"
			case "session":
				other.Request.Session = "foreign"
			case "target":
				other.Request.Target.Provider = "foreign"
			case "path":
				other.Request.WorkspacePath = "/foreign"
			case "attempt":
				other.Attempt = "foreign"
			}
			if _, err := fresh.Read(t.Context(), Scope(other), m.Artifacts[0].ID, 0); err == nil {
				t.Fatal("foreign scope read artifact")
			}
		})
	}
}

func TestCaptureRejectsTraversalSymlinksSecretsAndSpecialFiles(t *testing.T) {
	for _, kind := range []string{"traversal", "symlink", "hidden", "key", "fifo", "directory", "missing", "empty"} {
		t.Run(kind, func(t *testing.T) {
			s, task, dir := artifactFixture(t)
			outside := filepath.Join(t.TempDir(), "private.txt")
			if err := os.WriteFile(outside, []byte("private"), 0600); err != nil {
				t.Fatal(err)
			}
			path := "result.txt"
			switch kind {
			case "traversal":
				path = outside
			case "symlink":
				if err := os.Symlink(outside, filepath.Join(dir, path)); err != nil {
					t.Fatal(err)
				}
			case "hidden":
				path = ".env"
				os.WriteFile(filepath.Join(dir, path), []byte("secret"), 0600)
			case "key":
				path = "auth.key"
				os.WriteFile(filepath.Join(dir, path), []byte("secret"), 0600)
			case "fifo":
				if err := unix.Mkfifo(filepath.Join(dir, path), 0600); err != nil {
					t.Fatal(err)
				}
			case "directory":
				os.Mkdir(filepath.Join(dir, path), 0700)
			case "empty":
				os.WriteFile(filepath.Join(dir, path), nil, 0600)
			}
			ctx, cancel := context.WithTimeout(t.Context(), time.Second)
			defer cancel()
			m, err := s.Capture(ctx, task, dir, "![output]("+path+")")
			if err != nil || len(m.Artifacts) != 0 || len(m.Issues) != 1 {
				t.Fatal("unsafe artifact accepted", err)
			}
		})
	}
}

func TestPagedArtifactImportLostAcknowledgementRestartAndDigest(t *testing.T) {
	s, task, _ := artifactFixture(t)
	data := bytes.Repeat([]byte("UTF8不是文本协议\x00"), 13000)
	ref := reference(data)
	scope := Scope(task)
	var last p.ArtifactPage
	for offset := int64(0); offset < ref.Size; {
		last = p.ArtifactPage{Version: p.ArtifactVersion, Artifact: ref, Offset: offset, Data: data[offset:min(offset+p.ArtifactChunkBytes, ref.Size)]}
		status, err := s.Import(t.Context(), scope, last)
		if err != nil {
			t.Fatal(err)
		}
		fresh, err := Open(t.Context(), s.db, s.root)
		if err != nil {
			t.Fatal(err)
		}
		s = fresh
		repeat, err := s.Import(t.Context(), scope, last)
		if err != nil || repeat != status {
			t.Fatal("lost ack changed transfer", err)
		}
		offset = status.Offset
	}
	f, err := s.OpenFile(t.Context(), scope, ref)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	actual, err := io.ReadAll(f)
	if err != nil || !bytes.Equal(actual, data) {
		t.Fatal("corrupt transfer", err)
	}
	last.Data = append([]byte(nil), last.Data...)
	last.Data[0] ^= 0xff
	if _, err = s.Import(t.Context(), scope, last); !errors.Is(err, p.ErrConflict) {
		t.Fatal("duplicate conflicting bytes accepted", err)
	}
	ref.ID = p.Key("wrong-digest")
	ref.SHA256 = strings.Repeat("0", 64)
	ref.Size = 3
	if _, err = s.Import(t.Context(), scope, p.ArtifactPage{Version: p.ArtifactVersion, Artifact: ref, Data: []byte("bad")}); !errors.Is(err, p.ErrConflict) {
		t.Fatal("digest mismatch accepted", err)
	}
}

func TestGatewaySignedRangeExpiryRevocationAndForeignPublication(t *testing.T) {
	s, task, _ := artifactFixture(t)
	data := bytes.Repeat([]byte("download\n"), 18000)
	ref := reference(data)
	g, err := NewGateway(t.Context(), s, bytes.Repeat([]byte{7}, 32), GatewayConfig{PublicBaseURL: "https://download.example.invalid/hb-artifacts/", TTLSeconds: 60})
	if err != nil {
		t.Fatal(err)
	}
	var status p.ArtifactPublicationStatus
	for offset := int64(0); offset < ref.Size; {
		status, err = g.Publish(t.Context(), p.ArtifactPublication{Version: p.ArtifactVersion, Task: task.ID, Attempt: task.Attempt, Origin: task.Request.Origin, Action: "import", Page: p.ArtifactPage{Version: p.ArtifactVersion, Artifact: ref, Offset: offset, Data: data[offset:min(offset+p.ArtifactChunkBytes, ref.Size)]}}, task)
		if err != nil {
			t.Fatal(err)
		}
		offset = status.Offset
	}
	if !status.Complete || status.URL == "" {
		t.Fatal("not published")
	}
	u, _ := url.Parse(status.URL)
	read := func(target string, headers map[string]string) *httptest.ResponseRecorder {
		r := httptest.NewRequest("GET", target, nil)
		for k, v := range headers {
			r.Header.Set(k, v)
		}
		w := httptest.NewRecorder()
		g.PublicHandler().ServeHTTP(w, r)
		return w
	}
	w := read(u.RequestURI(), nil)
	if w.Code != 200 || !bytes.Equal(w.Body.Bytes(), data) || w.Header().Get("Referrer-Policy") != "no-referrer" {
		t.Fatal("download failed", w.Code)
	}
	w = read(u.RequestURI(), map[string]string{"Range": "bytes=3-19"})
	if w.Code != 206 || !bytes.Equal(w.Body.Bytes(), data[3:20]) {
		t.Fatal("range failed", w.Code)
	}
	changed := *u
	q := changed.Query()
	q.Set("mode", "download")
	changed.RawQuery = q.Encode()
	if read(changed.RequestURI(), nil).Code != 403 {
		t.Fatal("tampered signature accepted")
	}
	foreign := p.ArtifactPublication{Version: p.ArtifactVersion, Task: task.ID, Attempt: task.Attempt, Origin: task.Request.Origin, Action: "link", Page: p.ArtifactPage{Artifact: ref}}
	foreign.Origin.Actor = "foreign"
	if _, err = g.Publish(t.Context(), foreign, task); !errors.Is(err, p.ErrForbidden) {
		t.Fatal("foreign origin published", err)
	}
	previous := g.now
	g.now = func() time.Time { return previous().Add(2 * time.Minute) }
	if read(u.RequestURI(), nil).Code != 403 {
		t.Fatal("expired URL accepted")
	}
	g.now = previous
	foreign.Origin = task.Request.Origin
	foreign.Action = "revoke"
	if v, err := g.Publish(t.Context(), foreign, task); err != nil || !v.Revoked {
		t.Fatal("revoke failed", err)
	}
	fresh, err := NewGateway(t.Context(), s, bytes.Repeat([]byte{7}, 32), GatewayConfig{PublicBaseURL: "https://download.example.invalid/hb-artifacts/", TTLSeconds: 60})
	if err != nil {
		t.Fatal(err)
	}
	g = fresh
	if read(u.RequestURI(), nil).Code != 404 {
		t.Fatal("revocation lost after restart")
	}
}

func TestCaptureRepairPreservesPreviouslyPublishedFiles(t *testing.T) {
	s, task, dir := artifactFixture(t)
	if err := os.WriteFile(filepath.Join(dir, "original.txt"), []byte("original"), 0600); err != nil {
		t.Fatal(err)
	}
	text := "[original](original.txt) [missing](later.txt)"
	m, err := s.Capture(t.Context(), task, dir, text)
	if err != nil || len(m.Artifacts) != 1 || len(m.Issues) != 1 {
		t.Fatal("initial partial snapshot", err)
	}
	if err = os.WriteFile(filepath.Join(dir, "original.txt"), []byte("changed"), 0600); err != nil {
		t.Fatal(err)
	}
	if err = os.WriteFile(filepath.Join(dir, "later.txt"), []byte("recovered"), 0600); err != nil {
		t.Fatal(err)
	}
	fresh, err := Open(t.Context(), s.db, s.root)
	if err != nil {
		t.Fatal(err)
	}
	repaired, err := fresh.RetryCapture(t.Context(), task, dir, text)
	if err != nil || len(repaired.Artifacts) != 2 || len(repaired.Issues) != 0 || repaired.Artifacts[0] != m.Artifacts[0] {
		t.Fatal("repair overwrote existing snapshot", err)
	}
	page, err := fresh.Read(t.Context(), Scope(task), m.Artifacts[0].ID, 0)
	if err != nil || string(page.Data) != "original" {
		t.Fatal("repair recaptured already published file", err)
	}
}

func TestPrivateOutputDirectoryIsAnAuthorizedArtifactLocation(t *testing.T) {
	s, task, dir := artifactFixture(t)
	if err := os.Mkdir(filepath.Join(dir, ".private"), 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, ".private", "screenshot.png"), []byte("explicit task output"), 0600); err != nil {
		t.Fatal(err)
	}
	m, err := s.Capture(t.Context(), task, dir, "![screenshot](.private/screenshot.png)")
	if err != nil || len(m.Artifacts) != 1 || len(m.Issues) != 0 {
		t.Fatal("private output directory was confused with credentials", err)
	}
	for _, path := range []string{".private/.env", ".private/credentials.json", ".git/config", ".ssh/config", ".codex/auth.json"} {
		if safeRelative(path) {
			t.Fatal("credential/internal path allowed", path)
		}
	}
}

type blockedDownload struct {
	*httptest.ResponseRecorder
	entered chan struct{}
	release chan struct{}
	once    sync.Once
}

func (w *blockedDownload) Write(data []byte) (int, error) {
	w.once.Do(func() { close(w.entered); <-w.release })
	return w.ResponseRecorder.Write(data)
}

func TestSlowDownloadDoesNotBlockPublicationOrRevocation(t *testing.T) {
	s, task, _ := artifactFixture(t)
	data := []byte("download in progress")
	ref := reference(data)
	g, err := NewGateway(t.Context(), s, bytes.Repeat([]byte{7}, 32), GatewayConfig{PublicBaseURL: "https://download.example.invalid/hb-artifacts/"})
	if err != nil {
		t.Fatal(err)
	}
	op := p.ArtifactPublication{Version: p.ArtifactVersion, Task: task.ID, Attempt: task.Attempt, Origin: task.Request.Origin, Action: "import", Page: p.ArtifactPage{Version: p.ArtifactVersion, Artifact: ref, Data: data}}
	status, err := g.Publish(t.Context(), op, task)
	if err != nil {
		t.Fatal(err)
	}
	u, _ := url.Parse(status.URL)
	writer := &blockedDownload{ResponseRecorder: httptest.NewRecorder(), entered: make(chan struct{}), release: make(chan struct{})}
	done := make(chan struct{})
	go func() {
		defer close(done)
		g.PublicHandler().ServeHTTP(writer, httptest.NewRequest(http.MethodGet, u.RequestURI(), nil))
	}()
	select {
	case <-writer.entered:
	case <-time.After(time.Second):
		t.Fatal("download not active")
	}
	revoked := make(chan error, 1)
	go func() { op.Action = "revoke"; _, err := g.Publish(t.Context(), op, task); revoked <- err }()
	select {
	case err := <-revoked:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(time.Second):
		close(writer.release)
		<-done
		t.Fatal("slow download held gateway publication lock")
	}
	close(writer.release)
	<-done
	if writer.Code != 200 {
		t.Fatal("inflight download interrupted")
	}
	w := httptest.NewRecorder()
	g.PublicHandler().ServeHTTP(w, httptest.NewRequest(http.MethodGet, u.RequestURI(), nil))
	if w.Code != 404 {
		t.Fatal("new download accepted after revocation")
	}
}
