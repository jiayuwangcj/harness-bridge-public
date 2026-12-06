package artifact

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"golang.org/x/sys/unix"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"

	p "github.com/jiayuwangcj/harness-bridge-public/pkg/protocol"
)

type Store struct {
	db   *sql.DB
	root string
	mu   sync.Mutex
}

func Open(ctx context.Context, db *sql.DB, root string) (*Store, error) {
	if db == nil || !filepath.IsAbs(root) {
		return nil, p.ErrInvalid
	}
	if err := os.MkdirAll(root, 0700); err != nil {
		return nil, p.ErrUnavailable
	}
	info, err := os.Lstat(root)
	if err != nil || !info.IsDir() || info.Mode().Perm()&0077 != 0 {
		return nil, p.ErrForbidden
	}
	_, err = db.ExecContext(ctx, `CREATE TABLE IF NOT EXISTS hb_artifact_files(id TEXT PRIMARY KEY,scope TEXT NOT NULL,ref TEXT NOT NULL,offset INTEGER NOT NULL,complete INTEGER NOT NULL);
CREATE TABLE IF NOT EXISTS hb_artifact_manifests(scope TEXT PRIMARY KEY,data TEXT NOT NULL);`)
	if err != nil {
		return nil, err
	}
	return &Store{db: db, root: root}, nil
}

func Scope(t p.Task) string {
	r := t.Request
	return p.Key(p.Fingerprint(r.Origin), p.Fingerprint(r.Target), r.Workspace, r.WorkspacePath, r.Session, t.ID, t.Attempt)
}
func objectID(scope, id string) string { return p.Key(scope, id) }

func (s *Store) Manifest(ctx context.Context, scope string) (p.ArtifactManifest, error) {
	var manifest p.ArtifactManifest
	var raw string
	err := s.db.QueryRowContext(ctx, "SELECT data FROM hb_artifact_manifests WHERE scope=?", scope).Scan(&raw)
	if errors.Is(err, sql.ErrNoRows) {
		return manifest, p.ErrNotFound
	}
	if err != nil || json.Unmarshal([]byte(raw), &manifest) != nil {
		return manifest, p.ErrUnavailable
	}
	return manifest, nil
}

// Capture is idempotent even after a caller loses the response or the original
// file changes. Only links outside code and inside the authorized cwd qualify.
func (s *Store) Capture(ctx context.Context, task p.Task, workspace, text string) (p.ArtifactManifest, error) {
	return s.capture(ctx, task, workspace, text, false)
}

// RetryCapture retries only previously unsuccessful file captures. Existing
// artifacts keep their frozen bytes and identities, including across restarts.
func (s *Store) RetryCapture(ctx context.Context, task p.Task, workspace, text string) (p.ArtifactManifest, error) {
	return s.capture(ctx, task, workspace, text, true)
}

func (s *Store) capture(ctx context.Context, task p.Task, workspace, text string, retry bool) (p.ArtifactManifest, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	scope := Scope(task)
	if old, err := s.Manifest(ctx, scope); err == nil {
		if !retry || len(old.Issues) == 0 {
			return old, nil
		}
	} else if !errors.Is(err, p.ErrNotFound) {
		return old, err
	}
	manifest := p.ArtifactManifest{Version: p.ArtifactVersion, Task: task.ID, Attempt: task.Attempt, Artifacts: []p.Artifact{}}
	root, err := os.OpenRoot(workspace)
	if err != nil {
		return manifest, p.ErrForbidden
	}
	defer root.Close()
	seen := map[string]p.Artifact{}
	manifest.Text = TransformLinks(text, func(full, label, target string, image bool) string {
		if strings.HasPrefix(target, "hb-artifact:") {
			id := strings.TrimPrefix(target, "hb-artifact:")
			ref, _, complete, e := s.metadata(ctx, scope, id)
			if e != nil || !complete {
				manifest.Issues = append(manifest.Issues, "artifact_reference_unregistered")
				return label + "（附件引用未获授权）"
			}
			if _, exists := seen[id]; !exists {
				seen[id] = ref
				manifest.Artifacts = append(manifest.Artifacts, ref)
			}
			return full
		}
		path, local := LocalReference(target)
		if !local {
			return full
		}
		if strings.Contains(filepath.Base(path), ":") {
			return full
		} // Source line references are not downloads.
		rel := path
		if filepath.IsAbs(path) {
			rel, err = filepath.Rel(workspace, path)
			if err != nil {
				return full
			}
		}
		rel = filepath.Clean(rel)
		id := p.Key("artifact", scope, rel)
		if old, ok := seen[id]; ok {
			return artifactLink(label, old, image)
		}
		if len(manifest.Artifacts) >= p.MaxArtifacts {
			manifest.Issues = append(manifest.Issues, "artifact_count_limit")
			return label + "（附件数量超出限制）"
		}
		if !safeRelative(rel) {
			manifest.Issues = append(manifest.Issues, "artifact_path_not_authorized")
			return label + "（附件路径未获授权）"
		}
		if old, _, _, e := s.metadata(ctx, scope, id); e == nil {
			seen[id] = old
			manifest.Artifacts = append(manifest.Artifacts, old)
			return artifactLink(label, old, image)
		}
		file, e := root.OpenFile(rel, os.O_RDONLY|unix.O_NONBLOCK, 0)
		if e != nil {
			manifest.Issues = append(manifest.Issues, "artifact_file_unavailable")
			return label + "（附件文件不可用）"
		}
		defer file.Close()
		before, e := file.Stat()
		if e != nil || !before.Mode().IsRegular() || before.Size() < 1 || before.Size() > p.MaxArtifactBytes {
			manifest.Issues = append(manifest.Issues, "artifact_size_or_type_invalid")
			return label + "（附件大小或类型不支持）"
		}
		temp, e := os.CreateTemp(s.root, ".capture-*")
		if e != nil {
			manifest.Issues = append(manifest.Issues, "artifact_snapshot_unavailable")
			return label + "（附件保存失败）"
		}
		defer os.Remove(temp.Name())
		hash := sha256.New()
		count, e := io.Copy(io.MultiWriter(temp, hash), io.LimitReader(file, p.MaxArtifactBytes+1))
		after, statErr := file.Stat()
		if e == nil {
			e = temp.Sync()
		}
		closeErr := temp.Close()
		if e != nil || closeErr != nil || statErr != nil || count != before.Size() || after.Size() != before.Size() || !before.ModTime().Equal(after.ModTime()) {
			manifest.Issues = append(manifest.Issues, "artifact_changed_or_snapshot_failed")
			return label + "（附件保存未确认）"
		}
		ref := p.Artifact{Version: p.ArtifactVersion, ID: id, Name: filepath.Base(rel), Size: count, SHA256: hex.EncodeToString(hash.Sum(nil))}
		probe, e := os.Open(temp.Name())
		if e != nil {
			manifest.Issues = append(manifest.Issues, "artifact_snapshot_unavailable")
			return label
		}
		var header [512]byte
		n, _ := probe.Read(header[:])
		probe.Close()
		ref.MediaType = http.DetectContentType(header[:n])
		if ref.Validate() != nil {
			manifest.Issues = append(manifest.Issues, "artifact_metadata_invalid")
			return label
		}
		if e = os.Rename(temp.Name(), s.path(scope, id)); e == nil {
			e = syncDir(s.root)
		}
		if e == nil {
			raw, _ := json.Marshal(ref)
			_, e = s.db.ExecContext(ctx, "INSERT INTO hb_artifact_files(id,scope,ref,offset,complete) VALUES(?,?,?,?,1)", objectID(scope, id), scope, string(raw), count)
		}
		if e != nil {
			manifest.Issues = append(manifest.Issues, "artifact_snapshot_unavailable")
			return label + "（附件保存失败）"
		}
		seen[id] = ref
		manifest.Artifacts = append(manifest.Artifacts, ref)
		return artifactLink(label, ref, image)
	})
	raw, _ := json.Marshal(manifest)
	if len(raw) > p.MaxPayload {
		return manifest, p.ErrInvalid
	}
	_, err = s.db.ExecContext(ctx, "INSERT INTO hb_artifact_manifests(scope,data) VALUES(?,?) ON CONFLICT(scope) DO UPDATE SET data=excluded.data", scope, string(raw))
	if err != nil {
		return manifest, err
	}
	return s.Manifest(ctx, scope)
}

func safeRelative(rel string) bool {
	if rel == "." || rel == ".." || filepath.IsAbs(rel) || strings.HasPrefix(rel, ".."+string(filepath.Separator)) {
		return false
	}
	for _, part := range strings.Split(filepath.ToSlash(rel), "/") {
		if strings.ContainsAny(part, "\x00\r\n") || part == ".git" || part == ".ssh" || part == ".codex" || part == ".claude" || part == ".aws" || part == ".azure" || part == ".config" {
			return false
		}
	}
	name := strings.ToLower(filepath.Base(rel))
	if name == ".env" || strings.HasPrefix(name, ".env.") || name == ".zhenv" || name == "id_rsa" || name == "id_ed25519" || name == "credentials" || name == "credentials.json" || name == "auth.json" {
		return false
	}
	ext := strings.ToLower(filepath.Ext(rel))
	return ext != ".key" && ext != ".pem" && ext != ".p12" && ext != ".pfx"
}
func artifactLink(label string, ref p.Artifact, image bool) string {
	prefix := ""
	if image {
		prefix = "!"
	}
	return prefix + "[" + label + "](hb-artifact:" + ref.ID + ")"
}
func (s *Store) path(scope, id string) string {
	return filepath.Join(s.root, objectID(scope, id)+".blob")
}
func syncDir(root string) error {
	f, e := os.Open(root)
	if e != nil {
		return e
	}
	defer f.Close()
	return f.Sync()
}

func (s *Store) metadata(ctx context.Context, scope, id string) (p.Artifact, int64, bool, error) {
	var ref p.Artifact
	var raw, owner string
	var offset int64
	var complete bool
	err := s.db.QueryRowContext(ctx, "SELECT scope,ref,offset,complete FROM hb_artifact_files WHERE id=?", objectID(scope, id)).Scan(&owner, &raw, &offset, &complete)
	if errors.Is(err, sql.ErrNoRows) {
		return ref, 0, false, p.ErrNotFound
	}
	if err != nil {
		return ref, 0, false, err
	}
	if owner != scope || json.Unmarshal([]byte(raw), &ref) != nil || ref.Validate() != nil {
		return ref, 0, false, p.ErrForbidden
	}
	return ref, offset, complete, nil
}

func (s *Store) OpenFile(ctx context.Context, scope string, ref p.Artifact) (*os.File, error) {
	known, offset, complete, err := s.metadata(ctx, scope, ref.ID)
	if err != nil {
		return nil, err
	}
	if !complete || offset != ref.Size || known != ref {
		return nil, p.ErrConflict
	}
	root, err := os.OpenRoot(s.root)
	if err != nil {
		return nil, p.ErrUnavailable
	}
	defer root.Close()
	f, err := root.Open(objectID(scope, ref.ID) + ".blob")
	if err != nil {
		return nil, p.ErrUnavailable
	}
	info, err := f.Stat()
	if err != nil || !info.Mode().IsRegular() || info.Mode().Perm()&0077 != 0 || info.Size() != ref.Size {
		f.Close()
		return nil, p.ErrConflict
	}
	return f, nil
}

func (s *Store) Read(ctx context.Context, scope, id string, offset int64) (p.ArtifactPage, error) {
	ref, _, _, err := s.metadata(ctx, scope, id)
	if err != nil {
		return p.ArtifactPage{}, err
	}
	if offset < 0 || offset > ref.Size {
		return p.ArtifactPage{}, p.ErrInvalid
	}
	f, err := s.OpenFile(ctx, scope, ref)
	if err != nil {
		return p.ArtifactPage{}, err
	}
	defer f.Close()
	n := min(int64(p.ArtifactChunkBytes), ref.Size-offset)
	data := make([]byte, int(n))
	if _, err = f.ReadAt(data, offset); err != nil {
		return p.ArtifactPage{}, p.ErrUnavailable
	}
	return p.ArtifactPage{Version: p.ArtifactVersion, Artifact: ref, Offset: offset, Data: data}, nil
}

// Import persists each acknowledged offset, checks duplicate bytes and verifies
// the complete digest. A lost reply never requires restarting the transfer.
func (s *Store) Import(ctx context.Context, scope string, page p.ArtifactPage) (p.ArtifactPublicationStatus, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	ref := page.Artifact
	if scope == "" || page.Version != p.ArtifactVersion || ref.Validate() != nil || page.Offset < 0 || len(page.Data) > p.ArtifactChunkBytes || page.Offset+int64(len(page.Data)) > ref.Size {
		return p.ArtifactPublicationStatus{}, p.ErrInvalid
	}
	known, offset, complete, err := s.metadata(ctx, scope, ref.ID)
	if errors.Is(err, p.ErrNotFound) {
		if page.Offset != 0 {
			return p.ArtifactPublicationStatus{}, p.ErrConflict
		}
		raw, _ := json.Marshal(ref)
		_, err = s.db.ExecContext(ctx, "INSERT INTO hb_artifact_files(id,scope,ref,offset,complete) VALUES(?,?,?,?,0)", objectID(scope, ref.ID), scope, string(raw), 0)
		known = ref
	}
	if err != nil {
		return p.ArtifactPublicationStatus{}, err
	}
	if known != ref || page.Offset > offset || page.Offset < int64(0) {
		return p.ArtifactPublicationStatus{}, p.ErrConflict
	}
	root, err := os.OpenRoot(s.root)
	if err != nil {
		return p.ArtifactPublicationStatus{}, p.ErrUnavailable
	}
	defer root.Close()
	f, err := root.OpenFile(objectID(scope, ref.ID)+".blob", os.O_CREATE|os.O_RDWR, 0600)
	if err != nil {
		return p.ArtifactPublicationStatus{}, p.ErrUnavailable
	}
	defer f.Close()
	info, err := f.Stat()
	if err != nil || !info.Mode().IsRegular() || info.Mode().Perm()&0077 != 0 || info.Size() < offset {
		return p.ArtifactPublicationStatus{}, p.ErrConflict
	}
	if page.Offset < offset || complete {
		if page.Offset+int64(len(page.Data)) > offset {
			return p.ArtifactPublicationStatus{}, p.ErrConflict
		}
		old := make([]byte, len(page.Data))
		if _, err = f.ReadAt(old, page.Offset); err != nil || string(old) != string(page.Data) {
			return p.ArtifactPublicationStatus{}, p.ErrConflict
		}
	} else if len(page.Data) > 0 {
		if err = f.Truncate(offset); err == nil {
			_, err = f.WriteAt(page.Data, offset)
		}
		if err == nil {
			err = f.Sync()
		}
		if err != nil {
			return p.ArtifactPublicationStatus{}, p.ErrUnavailable
		}
		offset += int64(len(page.Data))
	}
	if offset == ref.Size && !complete {
		if _, err = f.Seek(0, io.SeekStart); err != nil {
			return p.ArtifactPublicationStatus{}, p.ErrUnavailable
		}
		h := sha256.New()
		if _, err = io.Copy(h, io.LimitReader(f, ref.Size+1)); err != nil || hex.EncodeToString(h.Sum(nil)) != ref.SHA256 {
			return p.ArtifactPublicationStatus{}, p.ErrConflict
		}
		complete = true
	}
	if _, err = s.db.ExecContext(ctx, "UPDATE hb_artifact_files SET offset=?,complete=? WHERE id=?", offset, complete, objectID(scope, ref.ID)); err != nil {
		return p.ArtifactPublicationStatus{}, err
	}
	return p.ArtifactPublicationStatus{Version: p.ArtifactVersion, ID: ref.ID, Offset: offset, Complete: complete}, nil
}

func (s *Store) Status(ctx context.Context, scope string, ref p.Artifact) (p.ArtifactPublicationStatus, error) {
	known, offset, complete, err := s.metadata(ctx, scope, ref.ID)
	if err != nil {
		return p.ArtifactPublicationStatus{}, err
	}
	if known != ref {
		return p.ArtifactPublicationStatus{}, p.ErrConflict
	}
	return p.ArtifactPublicationStatus{Version: p.ArtifactVersion, ID: ref.ID, Offset: offset, Complete: complete}, nil
}

func (s *Store) String() string { return fmt.Sprintf("artifact.Store(%s)", filepath.Base(s.root)) }
