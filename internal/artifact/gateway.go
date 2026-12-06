package artifact

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"errors"
	"fmt"
	"mime"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"time"

	p "github.com/jiayuwangcj/harness-bridge-public/pkg/protocol"
)

type GatewayConfig struct {
	PublicBaseURL  string `json:"public_base_url"`
	SigningKeyFile string `json:"signing_key_file"`
	TTLSeconds     int64  `json:"ttl_seconds,omitempty"`
}
type Gateway struct {
	store *Store
	key   []byte
	base  string
	path  string
	ttl   int64
	now   func() time.Time
	mu    sync.RWMutex
}

func NewGateway(ctx context.Context, store *Store, key []byte, config GatewayConfig) (*Gateway, error) {
	if store == nil || len(key) < 32 || !p.ValidArtifactBaseURL(config.PublicBaseURL) {
		return nil, p.ErrInvalid
	}
	if config.TTLSeconds == 0 {
		config.TTLSeconds = 86400
	}
	if config.TTLSeconds < 60 || config.TTLSeconds > 7*86400 {
		return nil, p.ErrInvalid
	}
	u, _ := url.Parse(config.PublicBaseURL)
	if u.Path == "" || u.Path == "/" {
		return nil, p.ErrInvalid
	}
	_, err := store.db.ExecContext(ctx, `CREATE TABLE IF NOT EXISTS hb_artifact_links(id TEXT PRIMARY KEY,scope TEXT NOT NULL,artifact TEXT NOT NULL,revoked INTEGER NOT NULL DEFAULT 0);`)
	if err != nil {
		return nil, err
	}
	return &Gateway{store: store, key: append([]byte(nil), key...), base: strings.TrimRight(config.PublicBaseURL, "/"), path: strings.TrimRight(u.Path, "/") + "/", ttl: config.TTLSeconds, now: time.Now}, nil
}
func (g *Gateway) PublicPath() string          { return g.path }
func (g *Gateway) PublicHandler() http.Handler { return http.HandlerFunc(g.serve) }

func (g *Gateway) Publish(ctx context.Context, op p.ArtifactPublication, task p.Task) (p.ArtifactPublicationStatus, error) {
	g.mu.Lock()
	defer g.mu.Unlock()
	if op.Version != p.ArtifactVersion || op.Task != task.ID || op.Attempt != task.Attempt || op.Origin != task.Request.Origin || !task.State.Terminal() || op.Page.Artifact.Validate() != nil {
		return p.ArtifactPublicationStatus{}, p.ErrForbidden
	}
	if op.Action != "import" && op.Action != "link" && op.Action != "revoke" {
		return p.ArtifactPublicationStatus{}, p.ErrInvalid
	}
	scope := Scope(task)
	id := p.Key("public-artifact", scope, op.Page.Artifact.ID)
	var owner, artifactID string
	var revoked bool
	err := g.store.db.QueryRowContext(ctx, "SELECT scope,artifact,revoked FROM hb_artifact_links WHERE id=?", id).Scan(&owner, &artifactID, &revoked)
	if errors.Is(err, sql.ErrNoRows) {
		_, err = g.store.db.ExecContext(ctx, "INSERT INTO hb_artifact_links(id,scope,artifact) VALUES(?,?,?)", id, scope, op.Page.Artifact.ID)
	} else if err == nil && (owner != scope || artifactID != op.Page.Artifact.ID) {
		return p.ArtifactPublicationStatus{}, p.ErrForbidden
	}
	if err != nil {
		return p.ArtifactPublicationStatus{}, err
	}
	if op.Action == "revoke" {
		_, err = g.store.db.ExecContext(ctx, "UPDATE hb_artifact_links SET revoked=1 WHERE id=?", id)
		return p.ArtifactPublicationStatus{Version: p.ArtifactVersion, ID: op.Page.Artifact.ID, Revoked: true}, err
	}
	if revoked {
		return p.ArtifactPublicationStatus{}, p.ErrForbidden
	}
	var status p.ArtifactPublicationStatus
	switch op.Action {
	case "import":
		status, err = g.store.Import(ctx, scope, op.Page)
	case "link":
		status, err = g.store.Status(ctx, scope, op.Page.Artifact)
	default:
		return status, p.ErrInvalid
	}
	if err != nil {
		return status, err
	}
	if status.Complete {
		status.Expires = g.now().Unix() + g.ttl
		mode := "download"
		if safeInline(op.Page.Artifact.MediaType) {
			mode = "inline"
		}
		q := url.Values{"expires": {strconv.FormatInt(status.Expires, 10)}, "mode": {mode}, "signature": {g.sign(id, op.Page.Artifact.SHA256, status.Expires, mode)}}
		status.URL = g.base + "/" + id + "/" + url.PathEscape(op.Page.Artifact.Name) + "?" + q.Encode()
	}
	return status, nil
}
func safeInline(mime string) bool {
	return mime == "image/png" || mime == "image/jpeg" || mime == "image/gif" || mime == "image/webp" || strings.HasPrefix(mime, "text/plain")
}
func (g *Gateway) sign(id, digest string, expires int64, mode string) string {
	h := hmac.New(sha256.New, g.key)
	fmt.Fprintf(h, "%s\n%s\n%d\n%s", id, digest, expires, mode)
	return hex.EncodeToString(h.Sum(nil))
}
func (g *Gateway) serve(w http.ResponseWriter, r *http.Request) {
	if r.Method != "GET" && r.Method != "HEAD" {
		http.Error(w, "method not allowed", 405)
		return
	}
	if !strings.HasPrefix(r.URL.Path, g.path) {
		http.NotFound(w, r)
		return
	}
	parts := strings.SplitN(strings.TrimPrefix(r.URL.Path, g.path), "/", 2)
	if len(parts) != 2 || !p.ArtifactDigest(parts[0]) {
		http.NotFound(w, r)
		return
	}
	q := r.URL.Query()
	expires, err := strconv.ParseInt(q.Get("expires"), 10, 64)
	mode := q.Get("mode")
	if err != nil || expires <= g.now().Unix() || expires > g.now().Unix()+g.ttl+60 || mode != "inline" && mode != "download" {
		http.Error(w, "link expired or invalid", 403)
		return
	}
	// Revocation prevents new downloads; an already opened stream may finish.
	// Never hold the publication lock for a mobile client's full transfer.
	var scope, id string
	var revoked bool
	if err = g.store.db.QueryRowContext(r.Context(), "SELECT scope,artifact,revoked FROM hb_artifact_links WHERE id=?", parts[0]).Scan(&scope, &id, &revoked); err != nil || revoked {
		http.NotFound(w, r)
		return
	}
	ref, _, _, err := g.store.metadata(r.Context(), scope, id)
	if err != nil || parts[1] != ref.Name || !hmac.Equal([]byte(q.Get("signature")), []byte(g.sign(parts[0], ref.SHA256, expires, mode))) {
		http.Error(w, "forbidden", 403)
		return
	}
	f, err := g.store.OpenFile(r.Context(), scope, ref)
	if err != nil {
		http.NotFound(w, r)
		return
	}
	defer f.Close()
	disposition := "attachment"
	if mode == "inline" && safeInline(ref.MediaType) {
		disposition = "inline"
	}
	w.Header().Set("Content-Type", ref.MediaType)
	w.Header().Set("Content-Disposition", mime.FormatMediaType(disposition, map[string]string{"filename": ref.Name}))
	w.Header().Set("X-Content-Type-Options", "nosniff")
	w.Header().Set("Referrer-Policy", "no-referrer")
	w.Header().Set("Content-Security-Policy", "default-src 'none'; sandbox")
	w.Header().Set("Cache-Control", "private, max-age=0, no-store")
	w.Header().Set("ETag", `"`+ref.SHA256+`"`)
	// The ordinary management API has a short write budget. Downloads are
	// bounded streams and may outlast it, especially on a roaming connection.
	_ = http.NewResponseController(w).SetWriteDeadline(time.Now().Add(15 * time.Minute))
	http.ServeContent(w, r, ref.Name, time.Time{}, f)
}
