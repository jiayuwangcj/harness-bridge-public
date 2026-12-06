package feishu

import (
	"context"
	"encoding/json"
	"time"

	p "github.com/jiayuwangcj/harness-bridge-public/pkg/protocol"
)

const inputResponseDelay = 2 * time.Second

func (f *Frontend) openAttention(ctx context.Context) error {
	_, err := f.db.ExecContext(ctx, `CREATE TABLE IF NOT EXISTS hb_feishu_input_attention(id TEXT PRIMARY KEY,received BIGINT NOT NULL,data TEXT NOT NULL,done INTEGER NOT NULL DEFAULT 0);
CREATE TABLE IF NOT EXISTS hb_feishu_ingress_issues(id TEXT PRIMARY KEY,stage TEXT NOT NULL,code TEXT NOT NULL,failures INTEGER NOT NULL,retry_after BIGINT NOT NULL);
CREATE TABLE IF NOT EXISTS hb_feishu_visible_results(task_id TEXT PRIMARY KEY,message TEXT NOT NULL,request TEXT NOT NULL);`)
	if err != nil {
		return err
	}
	_, err = f.db.ExecContext(ctx, `CREATE TABLE IF NOT EXISTS hb_feishu_reply_retries(id TEXT PRIMARY KEY,failures INTEGER NOT NULL,retry_after BIGINT NOT NULL);`)
	return err
}

// Intake never calls a model or a channel API. Its acknowledgement timer and
// original ingress commit together, including across duplicate platform events.
func (f *Frontend) acceptInput(ctx context.Context, id, kind, raw string) error {
	tx, err := f.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	res, err := tx.ExecContext(ctx, "INSERT INTO hb_feishu_ingress(id,kind,data) VALUES(?,?,?) ON CONFLICT DO NOTHING", id, kind, raw)
	if err != nil {
		return err
	}
	if n, err := res.RowsAffected(); err != nil {
		return err
	} else if n == 1 {
		if kind == "submit" || kind == "dialogue" || kind == "group_input" {
			var in Inbound
			if json.Unmarshal([]byte(raw), &in) != nil {
				return p.ErrInvalid
			}
			totalLimit, scopeLimit := f.config.PendingLimit, f.config.ScopePendingLimit
			if totalLimit == 0 {
				totalLimit = 512
			}
			if scopeLimit == 0 {
				scopeLimit = 32
			}
			var total, scoped int
			origin, _ := json.Marshal(in.Request.Origin)
			if err = tx.QueryRowContext(ctx, "SELECT COUNT(*),COALESCE(SUM(CASE WHEN json_extract(data,'$.request.origin')=json(?) THEN 1 ELSE 0 END),0) FROM (SELECT data FROM hb_feishu_ingress WHERE kind IN ('submit','dialogue','group_input') AND done=0 UNION ALL SELECT json_extract(s.data,'$.in') AS data FROM hb_feishu_supplements s WHERE s.state IN ('waiting','queued','chosen','applying','unknown') AND NOT EXISTS(SELECT 1 FROM hb_feishu_ingress i WHERE i.id=s.source AND i.done=0))", string(origin)).Scan(&total, &scoped); err != nil {
				return err
			}
			if total > totalLimit || scoped > scopeLimit {
				if _, err = tx.ExecContext(ctx, "UPDATE hb_feishu_ingress SET done=1 WHERE id=?", id); err != nil {
					return err
				}
				if err = f.queueNotice(ctx, tx, "overload:"+id, in, "本条未提交：待处理消息已达到积压保护上限。请先查看或取消排队任务；停止、状态与恢复按钮仍可使用。", sourceWarning, noticeAction{Label: "查看任务", Command: "/ps"}, noticeAction{Label: "停止任务", Command: "/stop"}); err != nil {
					return err
				}
				return tx.Commit()
			}
		}
		if _, err = tx.ExecContext(ctx, "INSERT INTO hb_feishu_input_attention(id,received,data) VALUES(?,?,?)", id, time.Now().UnixMilli(), raw); err != nil {
			return err
		}
	}
	return tx.Commit()
}

// AttentionOnce supplies a delayed, truthful intake acknowledgement independently
// of model, admission and card workers. Fast visible replies suppress it. It is
// a receipt, never evidence of model execution, admission or successful control.
func (f *Frontend) AttentionOnce(ctx context.Context) error {
	rows, err := f.db.QueryContext(ctx, "SELECT id,data FROM hb_feishu_input_attention WHERE done=0 AND received<=? ORDER BY rowid LIMIT 128", time.Now().Add(-inputResponseDelay).UnixMilli())
	if err != nil {
		return err
	}
	type item struct{ id, raw string }
	var items []item
	for rows.Next() {
		var v item
		if err = rows.Scan(&v.id, &v.raw); err != nil {
			rows.Close()
			return err
		}
		items = append(items, v)
	}
	err = rows.Err()
	rows.Close()
	if err != nil {
		return err
	}
	for _, v := range items {
		var in Inbound
		if json.Unmarshal([]byte(v.raw), &in) != nil {
			return p.ErrInvalid
		}
		visible, err := f.inputResponded(ctx, in.Message, in.Request.Origin)
		if err != nil {
			return err
		}
		tx, err := f.db.BeginTx(ctx, nil)
		if err != nil {
			return err
		}
		if !visible && f.authorized(in.Request) {
			raw, _ := json.Marshal(in.Request)
			text := "已收到。"
			if in.UnboundOnboarding {
				text = "正在核对工作目录。"
			}
			_, err = tx.ExecContext(ctx, "INSERT INTO hb_feishu_receipts(id,message,thread,text,request,source) VALUES(?,?,?,?,?,?) ON CONFLICT DO NOTHING", "attention:"+v.id, in.Message, in.Request.Origin.Thread != "", text, string(raw), sourceSystem)
		}
		if err == nil {
			_, err = tx.ExecContext(ctx, "UPDATE hb_feishu_input_attention SET done=1 WHERE id=?", v.id)
		}
		if err == nil {
			err = tx.Commit()
		}
		_ = tx.Rollback()
		if err != nil {
			return err
		}
	}
	return nil
}

func (f *Frontend) inputResponded(ctx context.Context, message string, origin p.Origin) (bool, error) {
	var visible bool
	raw, _ := json.Marshal(origin)
	err := f.db.QueryRowContext(ctx, `SELECT
EXISTS(SELECT 1 FROM hb_feishu_receipts WHERE message=? AND json_extract(request,'$.origin')=json(?) AND done=1 AND id NOT LIKE 'attention:%') OR
EXISTS(SELECT 1 FROM hb_feishu_visible_results WHERE message=? AND json_extract(request,'$.origin')=json(?)) OR
EXISTS(SELECT 1 FROM hb_feishu_task_views WHERE json_extract(data,'$.request.request_id')=? AND json_extract(data,'$.request.origin')=json(?) AND message<>'' AND state='known') OR
EXISTS(SELECT 1 FROM hb_feishu_session_prompts WHERE json_extract(data,'$.in.message')=? AND json_extract(data,'$.in.request.origin')=json(?) AND message<>'') OR
EXISTS(SELECT 1 FROM hb_feishu_supplements WHERE json_extract(data,'$.in.message')=? AND json_extract(data,'$.in.request.origin')=json(?) AND message<>'')`, message, string(raw), message, string(raw), message, string(raw), message, string(raw), message, string(raw)).Scan(&visible)
	return visible, err
}
