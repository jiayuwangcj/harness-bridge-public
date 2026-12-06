package feishu

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"image"
	_ "image/gif"
	_ "image/jpeg"
	_ "image/png"
	"io"
	"path/filepath"
	"strings"
	"time"

	"github.com/jiayuwangcj/harness-bridge-public/internal/artifact"
	"github.com/jiayuwangcj/harness-bridge-public/pkg/port"
	p "github.com/jiayuwangcj/harness-bridge-public/pkg/protocol"
)

type ArtifactOptions struct {
	Native        bool `json:"native"`
	ExternalLinks bool `json:"external_links"`
}
type artifactFile struct {
	Ref           p.Artifact `json:"ref"`
	Delivery      string     `json:"delivery,omitempty"`
	Kind          string     `json:"kind,omitempty"`
	Native        string     `json:"native"`
	UploadKey     string     `json:"upload_key,omitempty"`
	Message       string     `json:"message,omitempty"`
	FirstAttempt  int64      `json:"first_attempt,omitempty"`
	PublishOffset int64      `json:"publish_offset"`
	URL           string     `json:"url,omitempty"`
	Expires       int64      `json:"expires,omitempty"`
	LinkNotice    string     `json:"link_notice,omitempty"`
	Error         string     `json:"error,omitempty"`
}
type artifactJob struct {
	CaptureRetry bool                `json:"capture_retry,omitempty"`
	Revoke       string              `json:"revoke,omitempty"`
	LinksOnly    bool                `json:"links_only,omitempty"`
	ID           string              `json:"id"`
	Task         p.Task              `json:"task"`
	Manifest     *p.ArtifactManifest `json:"manifest,omitempty"`
	Files        []artifactFile      `json:"files,omitempty"`
	Error        string              `json:"error,omitempty"`
}

func (f *Frontend) openArtifacts(ctx context.Context) error {
	_, err := f.db.ExecContext(ctx, `CREATE TABLE IF NOT EXISTS hb_feishu_artifact_jobs(id TEXT PRIMARY KEY,origin TEXT NOT NULL,state TEXT NOT NULL,data TEXT NOT NULL,updated INTEGER NOT NULL DEFAULT 0);`)
	if err != nil || f.config.Artifacts == nil {
		return err
	}
	f.artifactStore, err = artifact.Open(ctx, f.db, filepath.Join(f.config.StateDir, "artifacts"))
	if err != nil {
		return err
	}
	rows, err := f.db.QueryContext(ctx, "SELECT data FROM hb_feishu_artifact_jobs WHERE state IN ('queued','active')")
	if err != nil {
		return err
	}
	var interrupted []artifactJob
	for rows.Next() {
		var raw string
		var job artifactJob
		if rows.Scan(&raw) != nil || json.Unmarshal([]byte(raw), &job) != nil {
			rows.Close()
			return p.ErrInvalid
		}
		for i := range job.Files {
			if job.Files[i].Native == "uploading" {
				job.Files[i].Native = "unknown_upload"
				job.Error = "upload_response_unknown"
			}
		}
		interrupted = append(interrupted, job)
	}
	err = rows.Err()
	rows.Close()
	if err != nil {
		return err
	}
	for _, job := range interrupted {
		if job.Error != "" {
			if err = f.saveArtifactJob(ctx, job, "blocked"); err != nil {
				return err
			}
		}
	}
	return nil
}
func artifactJobID(t p.Task) string { return p.Key("artifact-delivery", artifact.Scope(t)) }
func (f *Frontend) queueArtifacts(ctx context.Context, task p.Task) (string, error) {
	if f.config.Artifacts == nil || !task.State.Terminal() || task.Request.Origin.Frontend != f.config.ID || !f.authorized(task.Request) {
		return "", p.ErrForbidden
	}
	job := artifactJob{ID: artifactJobID(task), Task: task}
	raw, _ := json.Marshal(job)
	_, err := f.db.ExecContext(ctx, "INSERT INTO hb_feishu_artifact_jobs(id,origin,state,data) VALUES(?,?,'queued',?) ON CONFLICT DO NOTHING", job.ID, p.Fingerprint(task.Request.Origin), string(raw))
	if err != nil {
		return "", err
	}
	return job.ID, nil
}
func (f *Frontend) loadArtifactJob(ctx context.Context, id string) (artifactJob, string, error) {
	var raw, state string
	var job artifactJob
	err := f.db.QueryRowContext(ctx, "SELECT state,data FROM hb_feishu_artifact_jobs WHERE id=?", id).Scan(&state, &raw)
	if err != nil {
		return job, state, err
	}
	if json.Unmarshal([]byte(raw), &job) != nil {
		return job, state, p.ErrInvalid
	}
	return job, state, nil
}
func (f *Frontend) saveArtifactJob(ctx context.Context, job artifactJob, state string) error {
	raw, _ := json.Marshal(job)
	_, err := f.db.ExecContext(ctx, "UPDATE hb_feishu_artifact_jobs SET state=?,data=?,updated=? WHERE id=?", state, string(raw), time.Now().UnixMilli(), job.ID)
	return err
}

// Freeze the text independently of slow uploads. Existing attempted messages
// retain their exact old payload/UUID; artifacts use a separate durable queue.
func (f *Frontend) prepareArtifactDelivery(ctx context.Context, d p.Delivery, task p.Task, text string) (string, error) {
	if f.config.Artifacts == nil || !artifact.HasLocalLinks(text) {
		return text, nil
	}
	if _, err := f.queueArtifacts(ctx, task); err != nil {
		return "", err
	}
	var attempted int
	if err := f.db.QueryRowContext(ctx, "SELECT count(*) FROM hb_feishu_sent WHERE id=?", p.Key("result:"+d.ID, "0")[:32]).Scan(&attempted); err != nil {
		return "", err
	}
	if attempted > 0 {
		return text, nil
	}
	return artifact.TransformLinks(text, func(full, label, target string, image bool) string {
		_, local := artifact.LocalReference(target)
		if !local && !strings.HasPrefix(target, "hb-artifact:") {
			return full
		}
		if strings.Contains(filepath.Base(target), ":") && !strings.HasPrefix(target, "hb-artifact:") {
			return full
		}
		return label + "（附件另行投递）"
	}), nil
}

func (f *Frontend) artifactNotice(ctx context.Context, job artifactJob, id, text string, source messageSource) error {
	raw, _ := json.Marshal(job.Task.Request)
	_, err := f.db.ExecContext(ctx, "INSERT INTO hb_feishu_receipts(id,message,thread,text,request,source) VALUES(?,?,?,?,?,?) ON CONFLICT DO NOTHING", id, job.Task.Request.RequestID, job.Task.Request.Origin.Thread != "", text, string(raw), source)
	return err
}

func (f *Frontend) ArtifactsOnce(ctx context.Context) error {
	if f.config.Artifacts == nil {
		return nil
	}
	rows, err := f.db.QueryContext(ctx, "SELECT id FROM hb_feishu_artifact_jobs WHERE state IN ('queued','active') ORDER BY updated,rowid LIMIT 128")
	if err != nil {
		return err
	}
	var ids []string
	for rows.Next() {
		var id string
		if err = rows.Scan(&id); err != nil {
			break
		}
		ids = append(ids, id)
	}
	if err == nil {
		err = rows.Err()
	}
	rows.Close()
	if err != nil {
		return err
	}
	for _, id := range ids {
		if _, busy := f.artifactActive.LoadOrStore(id, true); busy {
			continue
		}
		func() {
			defer f.artifactActive.Delete(id)
			run, cancel := context.WithTimeout(ctx, 100*time.Second)
			defer cancel()
			err = f.processArtifacts(run, id)
		}()
		return err
	}
	return nil
}

func (f *Frontend) artifactOp(ctx context.Context, job artifactJob, action string, args any) (json.RawMessage, error) {
	in := Inbound{Request: job.Task.Request}
	return f.agentOperation(ctx, p.Key(job.ID, action), in, action, args)
}
func sameArtifactTask(a, b p.Task) bool {
	return a.ID == b.ID && a.Attempt == b.Attempt && p.Fingerprint(a.Request) == p.Fingerprint(b.Request)
}

func (f *Frontend) processArtifacts(ctx context.Context, id string) error {
	job, state, err := f.loadArtifactJob(ctx, id)
	if err != nil {
		return err
	}
	if state == "done" || state == "blocked" {
		return nil
	}
	current, err := f.client.Get(ctx, job.Task.ID)
	if err != nil || !sameArtifactTask(current, job.Task) || !current.State.Terminal() || !f.authorized(job.Task.Request) {
		return f.blockArtifacts(ctx, job, "artifact_source_not_confirmed")
	}
	if job.Revoke != "" {
		return f.revokeArtifacts(ctx, job)
	}
	if job.Manifest == nil {
		raw, e := f.artifactOp(ctx, job, "artifacts", map[string]any{"task": job.Task.ID, "retry": job.CaptureRetry})
		if e != nil {
			return f.blockArtifacts(ctx, job, "artifact_snapshot_unavailable")
		}
		var manifest p.ArtifactManifest
		if json.Unmarshal(raw, &manifest) != nil || manifest.Version != p.ArtifactVersion || manifest.Task != job.Task.ID || manifest.Attempt != job.Task.Attempt || len(manifest.Artifacts) > p.MaxArtifacts {
			return f.blockArtifacts(ctx, job, "artifact_manifest_invalid")
		}
		seen := map[string]bool{}
		oldFiles := map[string]artifactFile{}
		for _, entry := range job.Files {
			oldFiles[entry.Ref.ID] = entry
		}
		job.Files = nil
		for _, ref := range manifest.Artifacts {
			if ref.Validate() != nil || seen[ref.ID] {
				return f.blockArtifacts(ctx, job, "artifact_manifest_invalid")
			}
			seen[ref.ID] = true
			if old, ok := oldFiles[ref.ID]; ok {
				if old.Ref != ref {
					return f.blockArtifacts(ctx, job, "artifact_manifest_conflict")
				}
				job.Files = append(job.Files, old)
			} else {
				job.Files = append(job.Files, artifactFile{Ref: ref, Native: "pending"})
			}
		}
		job.Manifest = &manifest
		if err = f.saveArtifactJob(ctx, job, "active"); err != nil {
			return err
		}
	}
	blocked := false
	for i := range job.Files {
		entry := &job.Files[i]
		if err = f.cacheArtifact(ctx, job, entry.Ref); err != nil {
			entry.Error = "artifact_download_unavailable"
			blocked = true
			continue
		}
		if entry.Delivery == "" {
			kind := f.nativeArtifactKind(ctx, job.Task, entry.Ref)
			if entry.UploadKey == "" && entry.FirstAttempt == 0 {
				entry.Kind = kind
			}
			entry.Delivery = "native"
			if job.LinksOnly || !f.config.Artifacts.Native || kind == "" || entry.Native == "external_only" {
				entry.Delivery = "link"
			}
			// A legacy message already attempted must keep its original key,
			// kind and UUID until reconciled. New policy cannot replace it.
			if entry.FirstAttempt != 0 && entry.Native != "delivered" && !job.LinksOnly {
				entry.Delivery = "native"
			}
			if err = f.saveArtifactJob(ctx, job, "active"); err != nil {
				return err
			}
		}
		if entry.Delivery == "native" {
			if err = f.sendArtifactNative(ctx, &job, i); err != nil {
				entry.Error = artifactError(err)
				blocked = true
			}
		} else {
			if entry.Native != "delivered" {
				entry.Native = "external_only"
			}
			if !f.config.Artifacts.ExternalLinks {
				entry.Error = "artifact_gateway_not_enabled"
				blocked = true
			} else if entry.URL == "" {
				if err = f.publishArtifact(ctx, &job, i); err != nil {
					entry.Error = "artifact_publication_unavailable"
					blocked = true
				} else {
					entry.Error = ""
				}
			}
		}
		if err = f.saveArtifactJob(ctx, job, "active"); err != nil {
			return err
		}
		if entry.Delivery == "link" && entry.URL != "" && entry.LinkNotice == "" {
			noticeID := p.Key(job.ID, entry.Ref.ID, "link", fmt.Sprint(entry.Expires))
			text := "[查看或下载 " + entry.Ref.Name + "](" + entry.URL + ")\n有效期至 " + time.Unix(entry.Expires, 0).Format("01-02 15:04") + "。"
			if err = f.artifactNotice(ctx, job, noticeID, text, sourceSystem); err != nil {
				return err
			}
			entry.LinkNotice = noticeID
		}
	}
	if len(job.Manifest.Issues) > 0 {
		blocked = true
		job.Error = "artifact_snapshot_incomplete"
	}
	if blocked {
		return f.blockArtifacts(ctx, job, "artifact_delivery_requires_recovery")
	}
	job.Error = ""
	return f.saveArtifactJob(ctx, job, "done")
}
func artifactError(err error) string {
	var rejected *port.ArtifactRejected
	if errors.As(err, &rejected) {
		return rejected.Code
	}
	if errors.Is(err, p.ErrUnsupported) {
		return "artifact_native_unsupported"
	}
	return "artifact_delivery_unknown"
}
func (f *Frontend) blockArtifacts(ctx context.Context, job artifactJob, code string) error {
	job.Error = code
	if err := f.saveArtifactJob(context.WithoutCancel(ctx), job, "blocked"); err != nil {
		return err
	}
	ctx = context.WithoutCancel(ctx)
	tx, err := f.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	in := Inbound{Request: job.Task.Request, Message: job.Task.Request.RequestID}
	if err = f.queueNotice(ctx, tx, p.Key(job.ID, "warning", p.Fingerprint(job.Files), code), in, "图片／文件暂未发送成功，可重新发送。", sourceWarning, noticeAction{Label: "重新发送", Command: "/artifacts recover " + job.Task.ID, Task: job.Task.ID, Attempt: job.Task.Attempt}, noticeAction{Label: "查看状态", Command: "/artifacts status " + job.Task.ID, Task: job.Task.ID, Attempt: job.Task.Attempt}); err != nil {
		return err
	}
	return tx.Commit()
}
func (f *Frontend) cacheArtifact(ctx context.Context, job artifactJob, ref p.Artifact) error {
	scope := artifact.Scope(job.Task)
	status, err := f.artifactStore.Status(ctx, scope, ref)
	if errors.Is(err, p.ErrNotFound) {
		status = p.ArtifactPublicationStatus{}
	} else if err != nil {
		return err
	}
	for !status.Complete {
		if ctx.Err() != nil {
			return p.ErrUnavailable
		}
		raw, e := f.artifactOp(ctx, job, "artifact_read", map[string]any{"task": job.Task.ID, "artifact": ref.ID, "offset": status.Offset})
		if e != nil {
			return e
		}
		var page p.ArtifactPage
		if json.Unmarshal(raw, &page) != nil || page.Artifact != ref || page.Offset != status.Offset || len(page.Data) == 0 {
			return p.ErrConflict
		}
		status, err = f.artifactStore.Import(ctx, scope, page)
		if err != nil {
			return err
		}
	}
	return nil
}

func (f *Frontend) nativeArtifactKind(ctx context.Context, task p.Task, ref p.Artifact) string {
	if ref.Size >= 30_000_000 {
		return ""
	}
	if !strings.HasPrefix(ref.MediaType, "image/") {
		return "file"
	}
	// Product boundary is strictly below 10 MB; larger images use the proxy,
	// never the file-upload endpoint or a second redundant download message.
	if ref.Size >= 10_000_000 {
		return ""
	}
	if ref.MediaType == "image/png" || ref.MediaType == "image/jpeg" || ref.MediaType == "image/gif" {
		file, err := f.artifactStore.OpenFile(ctx, artifact.Scope(task), ref)
		if err == nil {
			defer file.Close()
			cfg, _, err := image.DecodeConfig(file)
			limit := 12000
			if ref.MediaType == "image/gif" {
				limit = 2000
			}
			if err == nil && cfg.Width > 0 && cfg.Height > 0 && cfg.Width <= limit && cfg.Height <= limit {
				return "image"
			}
		}
	}
	switch ref.MediaType {
	case "image/webp", "image/bmp", "image/tiff", "image/x-icon", "image/vnd.microsoft.icon", "image/heic":
		// Feishu validates these formats and their resolution at upload time.
		return "image"
	}
	return ""
}
func (f *Frontend) sendArtifactNative(ctx context.Context, job *artifactJob, index int) error {
	entry := &job.Files[index]
	if entry.Native == "delivered" || entry.Native == "external_only" {
		return nil
	}
	if entry.Native == "unknown_upload" {
		return &port.ArtifactRejected{Code: "upload_response_unknown"}
	}
	if f.artifactSender == nil {
		return p.ErrUnsupported
	}
	if entry.Kind == "" {
		entry.Kind = f.nativeArtifactKind(ctx, job.Task, entry.Ref)
	}
	if entry.Kind == "" {
		if f.config.Artifacts.ExternalLinks {
			entry.Native = "external_only"
			return nil
		}
		return &port.ArtifactRejected{Code: "artifact_native_size_limit"}
	}
	if entry.UploadKey == "" {
		file, err := f.artifactStore.OpenFile(ctx, artifact.Scope(job.Task), entry.Ref)
		if err != nil {
			return err
		}
		defer file.Close()
		entry.Native = "uploading"
		if err = f.saveArtifactJob(ctx, *job, "active"); err != nil {
			return err
		}
		key, err := f.artifactSender.Upload(ctx, entry.Ref, file, entry.Kind)
		if err != nil {
			var rejected *port.ArtifactRejected
			if errors.As(err, &rejected) {
				entry.Native = "rejected"
			} else {
				entry.Native = "unknown_upload"
			}
			return err
		}
		if key == "" {
			entry.Native = "unknown_upload"
			return p.ErrUnavailable
		}
		entry.UploadKey = key
		entry.Native = "uploaded"
		if err = f.saveArtifactJob(ctx, *job, "active"); err != nil {
			return err
		}
	}
	now := time.Now().UnixMilli()
	if entry.FirstAttempt != 0 && now-entry.FirstAttempt > int64(55*time.Minute/time.Millisecond) {
		entry.Native = "unknown_send"
		return &port.ArtifactRejected{Code: "artifact_send_requires_reconciliation"}
	}
	if entry.FirstAttempt == 0 {
		entry.FirstAttempt = now
	}
	entry.Native = "sending"
	if err := f.saveArtifactJob(ctx, *job, "active"); err != nil {
		return err
	}
	message, err := f.artifactSender.Send(ctx, job.Task, entry.Ref, entry.UploadKey, entry.Kind, p.Key(job.ID, entry.Ref.ID, "native")[:32])
	if err != nil {
		return err
	}
	if message == "" {
		return p.ErrUnavailable
	}
	entry.Message = message
	entry.Native = "delivered"
	entry.Error = ""
	return f.saveArtifactJob(ctx, *job, "active")
}
func (f *Frontend) publishArtifact(ctx context.Context, job *artifactJob, index int) error {
	publisher, ok := f.client.(port.ArtifactPublisher)
	if !ok {
		return p.ErrUnsupported
	}
	entry := &job.Files[index]
	file, err := f.artifactStore.OpenFile(ctx, artifact.Scope(job.Task), entry.Ref)
	if err != nil {
		return err
	}
	defer file.Close()
	for entry.PublishOffset < entry.Ref.Size {
		data := make([]byte, min(int64(p.ArtifactChunkBytes), entry.Ref.Size-entry.PublishOffset))
		if _, err = file.ReadAt(data, entry.PublishOffset); err != nil && err != io.EOF {
			return err
		}
		page := p.ArtifactPage{Version: p.ArtifactVersion, Artifact: entry.Ref, Offset: entry.PublishOffset, Data: data}
		status, err := publisher.PublishArtifact(ctx, p.ArtifactPublication{Version: p.ArtifactVersion, Task: job.Task.ID, Attempt: job.Task.Attempt, Origin: job.Task.Request.Origin, Action: "import", Page: page})
		if err != nil {
			return err
		}
		if status.Version != p.ArtifactVersion || status.ID != entry.Ref.ID || status.Offset < entry.PublishOffset+int64(len(data)) || status.Offset > entry.Ref.Size || status.Complete && status.Offset != entry.Ref.Size {
			return p.ErrConflict
		}
		entry.PublishOffset = status.Offset
		if status.Complete {
			entry.URL = status.URL
			entry.Expires = status.Expires
		}
		if err = f.saveArtifactJob(ctx, *job, "active"); err != nil {
			return err
		}
	}
	if entry.URL == "" {
		return p.ErrUnavailable
	}
	return nil
}

func (f *Frontend) artifactsControl(ctx context.Context, id string, in Inbound, args []string) error {
	if f.config.Artifacts == nil {
		return f.reject(ctx, id, in, "当前入口未启用产物投递。")
	}
	action := "status"
	taskID := ""
	if len(args) > 0 {
		action = args[0]
	}
	if len(args) > 1 {
		taskID = args[1]
	}
	if len(args) > 2 || action != "status" && action != "recover" && action != "link" && action != "revoke" {
		return f.reject(ctx, id, in, "用法：/artifacts [status|recover|link|revoke] [任务ID]；不重跑模型。")
	}
	if (action == "link" || action == "revoke") && !f.config.Artifacts.ExternalLinks {
		return f.reject(ctx, id, in, "当前入口未启用外链；原生附件投递可独立使用。")
	}
	if taskID == "" {
		var raw string
		err := f.db.QueryRowContext(ctx, "SELECT data FROM hb_feishu_artifact_jobs WHERE origin=? ORDER BY rowid DESC LIMIT 1", p.Fingerprint(in.Request.Origin)).Scan(&raw)
		if errors.Is(err, sql.ErrNoRows) {
			if action == "recover" || action == "link" {
				data, e := f.agentOperation(ctx, p.Key(id, "recent-artifacts"), in, "ps", map[string]any{})
				var tasks []p.Task
				if e != nil || json.Unmarshal(data, &tasks) != nil {
					return f.agentError(ctx, id, in, p.ErrUnavailable)
				}
				var order int64 = -1
				for _, candidate := range tasks {
					var out struct {
						Text string `json:"text"`
					}
					if candidate.Request.Origin == in.Request.Origin && candidate.State.Terminal() && candidate.Result != nil && json.Unmarshal(candidate.Result.Output, &out) == nil && artifact.HasLocalLinks(out.Text) && candidate.Order > order {
						taskID = candidate.ID
						order = candidate.Order
					}
				}
			}
			if taskID == "" {
				return f.finish(ctx, id, in, "本窗口尚无可恢复的产物记录；可指定已有任务 ID 查询或恢复。")
			}
		} else {
			var job artifactJob
			if err != nil || json.Unmarshal([]byte(raw), &job) != nil {
				return p.ErrUnavailable
			}
			taskID = job.Task.ID
		}
	}
	task, err := f.client.Get(ctx, taskID)
	if err != nil {
		return f.agentError(ctx, id, in, err)
	}
	if task.ID != taskID || task.Request.Origin != in.Request.Origin || !f.authorized(task.Request) {
		return f.agentError(ctx, id, in, p.ErrForbidden)
	}
	jobID := artifactJobID(task)
	if _, busy := f.artifactActive.LoadOrStore(jobID, true); busy {
		return f.finish(ctx, id, in, "产物正在读取或投递，工程任务与控制仍可继续；稍后可再次查询。")
	} else {
		defer f.artifactActive.Delete(jobID)
	}
	job, state, err := f.loadArtifactJob(ctx, jobID)
	if errors.Is(err, sql.ErrNoRows) {
		if action == "status" {
			return f.finish(ctx, id, in, "该任务尚无附件投递记录；可以直接要求重新发送原图片或文件，无需重新执行任务。")
		}
		if action == "revoke" {
			return f.reject(ctx, id, in, "该任务尚无已登记的外链。")
		}
		if _, err = f.queueArtifacts(ctx, task); err != nil {
			return f.agentError(ctx, id, in, err)
		}
		if action == "link" || action == "recover" {
			job, _, err = f.loadArtifactJob(ctx, jobID)
			if err != nil {
				return err
			}
			job.LinksOnly = action == "link"
			job.CaptureRetry = action == "recover"
			if err = f.saveArtifactJob(ctx, job, "queued"); err != nil {
				return err
			}
		}
		return f.finish(ctx, id, in, "正在准备附件。")
	}
	if err != nil {
		return err
	}
	if state == "revoked" && action != "status" {
		return f.reject(ctx, id, in, "该产物外链已撤销，旧外链不会重新启用；已投递的飞书附件保持原状态。")
	}
	if action == "recover" || action == "link" {
		if action == "recover" {
			job.LinksOnly = false
			if job.Manifest != nil && len(job.Manifest.Issues) > 0 {
				job.CaptureRetry = true
				job.Manifest = nil
			}
		}
		for i := range job.Files {
			entry := &job.Files[i]
			if action == "recover" && entry.Native == "unknown_upload" {
				entry.Native = "pending"
			}
			if action == "link" {
				entry.Delivery = "link"
				entry.URL = ""
				entry.Expires = 0
				entry.LinkNotice = ""
				entry.PublishOffset = 0
			}
		}
		job.Error = ""
		if err = f.saveArtifactJob(ctx, job, "queued"); err != nil {
			return err
		}
		return f.finish(ctx, id, in, "正在恢复附件投递。")
	}
	if action == "revoke" {
		job.Revoke = id
		if err = f.saveArtifactJob(ctx, job, "queued"); err != nil {
			return err
		}
		return f.finish(ctx, id, in, "正在撤销链接。")
	}
	lines := []string{"产物投递状态：" + state}
	if job.Manifest != nil && len(job.Manifest.Issues) > 0 {
		lines = append(lines, "捕获问题："+strings.Join(job.Manifest.Issues, ", "))
	}
	for _, entry := range job.Files {
		link := "未发布"
		if entry.URL != "" {
			link = "已发布"
		}
		lines = append(lines, entry.Ref.Name+" · 飞书："+entry.Native+" · 外链："+link+" · "+entry.Error)
	}
	if job.Error != "" {
		lines = append(lines, "需要核对："+job.Error)
	}
	return f.finish(ctx, id, in, strings.Join(lines, "\n"))
}

func (f *Frontend) revokeArtifacts(ctx context.Context, job artifactJob) error {
	publisher, ok := f.client.(port.ArtifactPublisher)
	if !ok {
		return f.blockArtifacts(ctx, job, "artifact_gateway_unsupported")
	}
	for i := range job.Files {
		entry := &job.Files[i]
		status, err := publisher.PublishArtifact(ctx, p.ArtifactPublication{Version: p.ArtifactVersion, Task: job.Task.ID, Attempt: job.Task.Attempt, Origin: job.Task.Request.Origin, Action: "revoke", Page: p.ArtifactPage{Version: p.ArtifactVersion, Artifact: entry.Ref}})
		if err != nil || !status.Revoked {
			return f.blockArtifacts(ctx, job, "artifact_revoke_unconfirmed")
		}
		entry.URL = ""
		entry.LinkNotice = ""
		entry.Expires = 0
		if err = f.saveArtifactJob(ctx, job, "active"); err != nil {
			return err
		}
	}
	if err := f.saveArtifactJob(ctx, job, "revoked"); err != nil {
		return err
	}
	return f.artifactNotice(ctx, job, p.Key(job.Revoke, "revoked"), "产物外链已撤销。飞书已投递的附件仍保留。", sourceSystem)
}
