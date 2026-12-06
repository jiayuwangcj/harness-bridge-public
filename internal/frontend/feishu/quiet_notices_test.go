package feishu

import (
	"context"
	"encoding/json"
	"errors"
	"path/filepath"
	"strings"
	"testing"
	"time"

	p "github.com/jiayuwangcj/harness-bridge-public/pkg/protocol"
)

func TestQuietResultRetriesKeepEnvelopeAndChunksAcrossUpgrade(t *testing.T) {
	for _, version := range []int{0, 2, 6, 7, 8} {
		t.Run(string(rune('a'+version)), func(t *testing.T) {
			c := configuration(filepath.Join(t.TempDir(), "front"))
			cl := &fakeClient{task: p.Task{ID: "task", Request: p.Request{Origin: c.Routes[0].Origin, RequestID: "anchor", Workspace: c.Routes[0].Workspace, WorkspacePath: c.Routes[0].Binding.Path, Session: c.Routes[0].Session, Target: c.Routes[0].Target}}}
			output := strings.Repeat("模型正文🙂", 2600)
			out, _ := json.Marshal(map[string]string{"text": output})
			d := p.Delivery{ID: "delivery", TaskID: "task", Origin: c.Routes[0].Origin, State: p.Succeeded, Result: &p.Result{Output: out, OutputSource: "model", Model: "model-config"}}
			var bodies, ids []string
			fail := true
			transport := func(_ context.Context, _, id string, _ bool, raw string) error {
				bodies = append(bodies, raw)
				ids = append(ids, id)
				if fail {
					return p.ErrUnavailable
				}
				return nil
			}
			f, err := Open(t.Context(), c, cl, transport)
			if err != nil {
				t.Fatal(err)
			}
			text := output
			if version > 0 {
				text = "任务：task\n状态：succeeded\n" + output + "\n实际模型：model-config"
				raw := renderMessageCard(split(text, 10000)[0], version)
				_, err = f.db.Exec("INSERT INTO hb_feishu_sent(id,fingerprint,first_attempt,render_version) VALUES(?,?,?,?)", p.Key("result:delivery", "0")[:32], p.Key("anchor", "true", raw), time.Now().UnixMilli(), version)
				if err != nil {
					t.Fatal(err)
				}
			}
			if err = f.Deliver(t.Context(), d); !errors.Is(err, p.ErrUnavailable) {
				t.Fatal(err)
			}
			if version == 0 && (strings.Contains(bodies[0], "background_style") || strings.Contains(bodies[0], "任务：") || strings.Contains(bodies[0], "model-config")) {
				t.Fatal("ordinary model output includes decoration or metadata")
			}
			_ = f.Close()
			f, err = Open(t.Context(), c, cl, transport)
			if err != nil {
				t.Fatal(err)
			}
			defer f.Close()
			fail = false
			if err = f.Deliver(t.Context(), d); err != nil {
				t.Fatal(err)
			}
			if bodies[0] != bodies[1] || ids[0] != ids[1] {
				t.Fatal("restart changed uncertain payload or UUID")
			}
			expected := split(text, 10000)
			if len(bodies) != len(expected)+1 {
				t.Fatal("upgrade changed chunk boundaries")
			}
			if err = f.Deliver(t.Context(), d); err != nil || len(bodies) != len(expected)+1 {
				t.Fatal("acknowledged chunks were resent", err)
			}
			if cl.submissions != 0 {
				t.Fatal("delivery replayed engineering work")
			}
		})
	}
}

func TestQuietStatusChangesOnlyAndRetiresExistingControls(t *testing.T) {
	c := configuration(filepath.Join(t.TempDir(), "front"))
	cl := &fakeClient{}
	f, err := Open(t.Context(), c, cl, nil)
	if err != nil {
		t.Fatal(err)
	}
	task := p.Task{ID: "task", Attempt: "attempt", State: p.Running, Sequence: 1, Request: p.Request{Origin: c.Routes[0].Origin, RequestID: "anchor", Workspace: c.Routes[0].Workspace, WorkspacePath: c.Routes[0].Binding.Path, Session: c.Routes[0].Session, Target: c.Routes[0].Target}, Result: &p.Result{Model: "model", Progress: "internal progress"}}
	cl.task = task
	calls := 0
	f.status = func(_ context.Context, current p.Task, previous, uuid string, _ int64) (string, error) {
		calls++
		if calls > 1 && previous != "owned-status" {
			t.Fatal("terminal state created a separate notification")
		}
		raw := renderTaskStatus(current, true)
		for _, key := range []string{"工作路径：", "运行模型配置：", "更新时间：", "最终结果另行投递", "工作区：", "internal progress"} {
			if strings.Contains(raw, key) {
				t.Fatal("status contains repetitive metadata", key)
			}
		}
		return "owned-status", nil
	}
	if err = f.trackTask(t.Context(), task); err != nil {
		t.Fatal(err)
	}
	if err = f.ProgressOnce(t.Context()); err != nil || calls != 1 {
		t.Fatal(err, calls)
	}
	cl.task.Sequence++
	cl.task.Result.Progress = "more internal progress"
	_, err = f.db.Exec("UPDATE hb_feishu_task_views SET updated=0")
	if err != nil {
		t.Fatal(err)
	}
	if err = f.ProgressOnce(t.Context()); err != nil || calls != 1 {
		t.Fatal("sequence/heartbeat caused a redundant patch", err, calls)
	}
	_ = f.Close()
	f, err = Open(t.Context(), c, cl, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	f.status = func(_ context.Context, current p.Task, previous, uuid string, _ int64) (string, error) {
		calls++
		if previous != "owned-status" || !current.State.Terminal() {
			t.Fatal("controls not retired in place")
		}
		return previous, nil
	}
	if err = f.ProgressOnce(t.Context()); err != nil || calls != 1 {
		t.Fatal("restart repeated unchanged notification", err)
	}
	cl.task.State = p.Succeeded
	cl.task.Sequence++
	if err = f.ProgressOnce(t.Context()); err != nil || calls != 2 {
		t.Fatal(err, calls)
	}
	cl.task.ID = "fast-task"
	if err = f.trackTask(t.Context(), cl.task); err != nil {
		t.Fatal(err)
	}
	if err = f.ProgressOnce(t.Context()); err != nil || calls != 2 {
		t.Fatal("fast completion created a success card", err, calls)
	}
}

func TestSystemSeverityAndPlainModelCards(t *testing.T) {
	for _, tc := range []struct {
		source messageSource
		color  string
	}{{sourceModel, ""}, {sourceManagement, ""}, {sourceSystem, "blue-50"}, {sourceWarning, "orange-50"}, {sourceError, "red-50"}} {
		version, err := tc.source.renderVersion()
		if err != nil {
			t.Fatal(err)
		}
		raw := renderMessageCard("test body", version)
		if tc.color == "" {
			if strings.Contains(raw, "background_style") || strings.Contains(raw, "header") {
				t.Fatal("model answer is colored")
			}
		} else if !strings.Contains(raw, `"background_style":"`+tc.color+`"`) {
			t.Fatal("wrong severity", tc.source)
		}
	}
	for _, tc := range []struct {
		state p.State
		color string
	}{{p.Failed, "red-50"}, {p.Unknown, "orange-50"}, {p.Cancelled, "orange-50"}} {
		raw := renderTaskStatus(p.Task{State: tc.state}, true)
		if !strings.Contains(raw, `"background_style":"`+tc.color+`"`) {
			t.Fatal("wrong task severity", tc.state)
		}
	}
}
