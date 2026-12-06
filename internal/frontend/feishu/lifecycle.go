package feishu

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/jiayuwangcj/harness-bridge-public/pkg/port"
	p "github.com/jiayuwangcj/harness-bridge-public/pkg/protocol"
)

func pauseNotice(code string) string {
	switch code {
	case "usageLimitExceeded":
		return "额度不足，已暂停；额度恢复后自动继续。"
	case "rateLimitExceeded":
		return "请求受限，已暂停；稍后自动继续。"
	default:
		return "任务已暂停，请查看状态。"
	}
}

func (f *Frontend) collectLifecycle(ctx context.Context, task, previous p.Task) (bool, error) {
	reader, ok := f.client.(port.TaskEventReader)
	if !ok {
		return true, nil
	}
	paused := previous.Result != nil && previous.Result.Phase == "paused" && !previous.State.Terminal()
	_, err := f.db.ExecContext(ctx, "INSERT INTO hb_feishu_lifecycle(task_id,sequence,paused) VALUES(?,?,?) ON CONFLICT DO NOTHING", task.ID, max(int64(0), previous.Sequence), paused)
	if err != nil {
		return false, err
	}
	var after int64
	if err = f.db.QueryRowContext(ctx, "SELECT sequence,paused FROM hb_feishu_lifecycle WHERE task_id=?", task.ID).Scan(&after, &paused); err != nil {
		return false, err
	}
	if after >= task.Sequence {
		return true, nil
	}
	readCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	events, err := reader.Events(readCtx, task.ID, after)
	cancel()
	if err != nil {
		return false, err
	}
	tx, err := f.db.BeginTx(ctx, nil)
	if err != nil {
		return false, err
	}
	defer tx.Rollback()
	sequence := after
	for _, event := range events {
		if event.TaskID != task.ID || event.Attempt != task.Attempt || event.Sequence != sequence+1 {
			return false, p.ErrConflict
		}
		if event.Sequence > task.Sequence {
			break
		}
		sequence = event.Sequence
		if event.State.Terminal() {
			if err = f.collectPreview(ctx, tx, task, event, "", false); err != nil {
				return false, err
			}
		}
		if event.Result != nil && event.Result.Preview != nil {
			if event.State != p.Running || event.Result.Validate() != nil {
				return false, p.ErrInvalid
			}
			if err = f.collectPreview(ctx, tx, task, event, event.Result.Preview.Text, false); err != nil {
				return false, err
			}
		}
		text, source := "", sourceSystem
		if event.Result != nil && event.Result.Phase == "paused" && !event.State.Terminal() {
			if !paused {
				text, source = pauseNotice(event.Result.ErrorCode), sourceWarning
			}
			paused = true
		} else if event.State.Terminal() {
			paused = false
		} else if event.State == p.Running && event.Result != nil && event.Result.Phase == "running" && paused {
			text = "已恢复执行。"
			paused = false
		}
		if text == "" && !task.State.Terminal() && event.State == p.Running && event.Result != nil && event.Result.OutputSource == "model" && event.Result.Phase == "running" && strings.TrimSpace(event.Result.Progress) != "" {
			digest := p.Key(event.Result.Progress)
			var oldAttempt, oldDigest string
			err = tx.QueryRowContext(ctx, "SELECT attempt,digest FROM hb_feishu_model_progress WHERE task_id=?", task.ID).Scan(&oldAttempt, &oldDigest)
			if err != nil && !errors.Is(err, sql.ErrNoRows) {
				return false, err
			}
			if oldAttempt != event.Attempt || oldDigest != digest {
				if f.preview != nil {
					if err = f.collectPreview(ctx, tx, task, event, event.Result.Progress, true); err != nil {
						return false, err
					}
				} else {
					text, source = event.Result.Progress, sourceModel
				}
				if _, err = tx.ExecContext(ctx, "INSERT INTO hb_feishu_model_progress(task_id,attempt,digest) VALUES(?,?,?) ON CONFLICT(task_id) DO UPDATE SET attempt=excluded.attempt,digest=excluded.digest", task.ID, event.Attempt, digest); err != nil {
					return false, err
				}
			}
		}
		if !task.State.Terminal() && event.Result != nil && (event.State == p.Unknown || event.Result.Phase == "provider_error") {
			if explanation, known := executionDiagnostics[event.Result.ErrorCode]; known {
				diagnosticID := "diagnostic:" + p.Key(task.ID, task.Attempt, event.Result.ErrorCode)
				actions := []noticeAction{{Label: "核对状态", Command: "/recover reconcile " + task.ID, Task: task.ID, Attempt: task.Attempt}, {Label: "查看任务", Command: "/ps"}}
				text := explanation + "\n诊断：" + event.Result.ErrorCode + "\n任务：" + task.ID
				if err = f.queueNotice(ctx, tx, diagnosticID, Inbound{Request: task.Request, Message: task.Request.RequestID}, text, sourceWarning, actions...); err != nil {
					return false, err
				}
			}
		}
		if !task.State.Terminal() && event.State == p.Running && event.Result != nil && event.Result.OutputSource == "system" && (event.Result.Phase == "authorization_required" || event.Result.Phase == "authorization_remote") && p.ValidDelegationID(event.Result.Progress) {
			op := event.Result.Progress
			text := "任务正在等待本机授权。请在执行节点的可信终端核对操作，密码请留在终端。\n操作编号：" + op
			if event.Result.Phase == "authorization_remote" {
				if f.config.AuthorizationURL == "" {
					text = "任务正在等待远程授权。当前飞书入口尚未配置授权页。\n操作编号：" + op
				} else {
					text = "任务正在等待远程授权。请打开[授权页](" + strings.TrimRight(f.config.AuthorizationURL, "/") + "/approve/" + op + ")核对操作并确认。\n操作编号：" + op
				}
			}
			if err = f.queueNotice(ctx, tx, "authorization:"+op, Inbound{Request: task.Request, Message: task.Request.RequestID}, text, sourceWarning); err != nil {
				return false, err
			}
		}
		if text != "" {
			id := "lifecycle:" + p.Key(task.ID, task.Attempt, fmt.Sprint(event.Sequence))
			var actions []noticeAction
			if source == sourceWarning && paused {
				actions = []noticeAction{{Label: "尝试继续", Command: "/resume " + task.ID, Task: task.ID, Attempt: task.Attempt}, {Label: "取消任务", Command: "/cancel " + task.ID, Task: task.ID, Attempt: task.Attempt}, {Label: "查看限额", Command: "/usage"}}
			}
			if err = f.queueNotice(ctx, tx, id, Inbound{Request: task.Request, Message: task.Request.RequestID}, text, source, actions...); err != nil {
				return false, err
			}
		}
	}
	if sequence == after {
		return false, p.ErrUnavailable
	}
	res, err := tx.ExecContext(ctx, "UPDATE hb_feishu_lifecycle SET sequence=?,paused=? WHERE task_id=? AND sequence=?", sequence, paused, task.ID, after)
	if err != nil {
		return false, err
	}
	if n, err := res.RowsAffected(); err != nil || n != 1 {
		return false, p.ErrConflict
	}
	if err = tx.Commit(); err != nil {
		return false, err
	}
	return sequence >= task.Sequence, nil
}
