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

func usageTask(c Config) p.Task {
	r := c.Routes[0]
	return p.Task{ID: "task", State: p.Succeeded, Request: p.Request{Origin: r.Origin, Target: r.Target, Workspace: r.Workspace, WorkspacePath: r.Binding.Path, Session: r.Session, RequestID: "anchor"}}
}
func usageDelivery(task p.Task, text string) p.Delivery {
	out, _ := json.Marshal(map[string]string{"text": text})
	return p.Delivery{ID: "delivery", TaskID: task.ID, Origin: task.Request.Origin, State: p.Succeeded, Result: &p.Result{OutputSource: "model", Output: out, Usage: json.RawMessage(`{"total":{"totalTokens":12345,"inputTokens":12000,"outputTokens":345,"cachedInputTokens":10000},"last":{"inputTokens":200,"outputTokens":20}}`)}}
}

func TestShortReplyFooterShowsActualModelAndQuotaOnceAcrossRecovery(t *testing.T) {
	c := configuration(filepath.Join(t.TempDir(), "front"))
	task := usageTask(c)
	d := usageDelivery(task, "完成。")
	d.Result.Model = "test-actual-model"
	queries := 0
	cl := &managedClient{fakeClient: fakeClient{task: task}, manage: func(op p.AgentOperation) (p.AgentResponse, error) {
		queries++
		if op.Origin != task.Request.Origin || op.Target != task.Request.Target || op.Workspace != task.Request.Workspace || op.Session != task.Request.Session || op.ID != p.Key("result-"+op.Action, c.ID, d.ID) || string(op.Arguments) != "{}" {
			t.Fatal("footer state query escaped original task scope")
		}
		if op.Action != "usage" && op.Action != "status" {
			t.Fatal("unexpected mutation")
		}
		return p.AgentResponse{Version: p.AgentVersion, Data: json.RawMessage(`{"rate_limits_available":true,"native":{"rateLimits":{"primary":{"usedPercent":25,"windowDurationMins":300}}},"next_model":{"model":"different-next-model","effort":"high"}}`)}, nil
	}}
	var bodies, ids []string
	fail := true
	send := func(_ context.Context, _, id string, _ bool, body string) error {
		bodies, ids = append(bodies, body), append(ids, id)
		if fail {
			return p.ErrUnavailable
		}
		return nil
	}
	f, err := Open(t.Context(), c, cl, send)
	if err != nil {
		t.Fatal(err)
	}
	if err = f.Deliver(t.Context(), d); !errors.Is(err, p.ErrUnavailable) {
		t.Fatal(err)
	}
	if !strings.Contains(bodies[0], "本次实际模型：test-actual-model") || !strings.Contains(bodies[0], "5小时 75.0%") || !strings.Contains(bodies[0], "思考强度：high") || !strings.Contains(bodies[0], "当前Agent：different-next-model") || strings.Contains(bodies[0], "Token：") {
		t.Fatal("short footer missing or attributed to next-model configuration")
	}
	_ = f.Close()
	f, err = Open(t.Context(), c, cl, send)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	fail = false
	if err = f.Deliver(t.Context(), d); err != nil {
		t.Fatal(err)
	}
	if queries != 2 || len(bodies) != 2 || bodies[0] != bodies[1] || ids[0] != ids[1] || cl.submissions != 0 {
		t.Fatal("footer recovery repeated query/model or changed the delivery")
	}
}

func TestFooterModelMissingAndQuotaResetAreExplicit(t *testing.T) {
	for _, raw := range []string{`{}`, `{"next_model":null}`, `invalid`} {
		if agentModelFooter(json.RawMessage(raw), nil) != "当前Agent：状态读取失败" {
			t.Fatal("concealed missing state")
		}
	}
	if got := agentModelFooter(json.RawMessage(`{"next_model":{"model":"provider/model-v1"}}`), nil); got != "当前Agent：provider/model-v1 · 思考强度：上游未报告（未显式设置）" {
		t.Fatal(got)
	}
	if got := agentModelFooter(json.RawMessage(`{"next_model":{}}`), nil); got != "当前Agent：默认（未显式设置） · 思考强度：上游未报告（未显式设置）" {
		t.Fatal(got)
	}
	zone := time.FixedZone("CST", 8*3600)
	now := time.Unix(2000000000, 0).In(zone)
	raw := json.RawMessage(`{"rate_limits_available":true,"native":{"rateLimits":{"primary":{"usedPercent":100,"windowDurationMins":300,"resetsAt":2000003600}}}}`)
	got := quotaFooter(raw, now)
	if !strings.Contains(got, "5小时 0.0%") || !strings.Contains(got, time.Unix(2000003600, 0).In(zone).Format("01-02 15:04 CST")+" 重置") || !strings.Contains(got, now.Format("01-02 15:04 CST")) || strings.Contains(got, "UTC") {
		t.Fatal("missing real reset timestamp", got)
	}
}

func TestFooterShowsResolvedEffortAndSeparatesActualFromNextConfiguration(t *testing.T) {
	for _, tc := range []struct {
		raw    string
		actual *p.Result
		want   []string
		absent string
	}{
		{`{"next_model":{"model":"model-a"},"effective_model":{"model":"model-a","effort":"high"},"effective_model_source":"native_config"}`, nil, []string{"思考强度：high（配置值）"}, "未显式设置"},
		{`{"next_model":{"model":"model-a","effort":"high"},"effective_model":{"model":"model-a","effort":"high"},"effective_model_source":"configured"}`, &p.Result{Model: "model-a", Effort: "medium"}, []string{"思考强度：high（配置值）", "本次实际模型：model-a · 思考强度：medium"}, ""},
		{`{"next_model":{"model":"model-a","effort":"max"},"effective_model_source":"configured"}`, &p.Result{Model: "model-a"}, []string{"max（配置值）", "本次思考强度：上游未报告"}, "本次实际模型：model-a · 思考强度：max"},
		{`{"next_model":{"model":"model-a"},"effective_model":{"model":"model-a","effort":"high"},"effective_model_source":"native_session"}`, &p.Result{Model: "model-a", Effort: "high"}, []string{"思考强度：high"}, "本次实际模型"},
	} {
		got := agentModelFooter(json.RawMessage(tc.raw), tc.actual)
		for _, want := range tc.want {
			if !strings.Contains(got, want) {
				t.Fatal("missing truthful effort", got)
			}
		}
		if tc.absent != "" && strings.Contains(got, tc.absent) {
			t.Fatal("misattributed effort", got)
		}
		status, err := renderAgentResponse("status", json.RawMessage(tc.raw))
		if err != nil || !strings.Contains(status, "思考强度：") {
			t.Fatal("status uses a different effort contract", err)
		}
	}
}

func TestAgentStatusFailureDoesNotDiscardQuotaOrReplayQueries(t *testing.T) {
	for _, kind := range []string{"offline", "unsupported", "malformed", "timeout"} {
		t.Run(kind, func(t *testing.T) {
			c := configuration(filepath.Join(t.TempDir(), "front"))
			task := usageTask(c)
			d := usageDelivery(task, "完成。")
			queries, sends := 0, 0
			client := &quotaContextClient{fakeClient: fakeClient{task: task}}
			client.query = func(ctx context.Context, op p.AgentOperation) (p.AgentResponse, error) {
				queries++
				if op.Action == "status" {
					switch kind {
					case "unsupported":
						return p.AgentResponse{}, p.ErrUnsupported
					case "malformed":
						return p.AgentResponse{Version: p.AgentVersion, Data: json.RawMessage(`{}`)}, nil
					case "timeout":
						<-ctx.Done()
						return p.AgentResponse{}, ctx.Err()
					default:
						return p.AgentResponse{}, p.ErrUnavailable
					}
				}
				if ctx.Err() != nil {
					return p.AgentResponse{}, ctx.Err()
				}
				return p.AgentResponse{Version: p.AgentVersion, Data: json.RawMessage(`{"rate_limits_available":true,"native":{"rateLimits":{"primary":{"usedPercent":10,"windowDurationMins":300}}}}`)}, nil
			}
			f, err := Open(t.Context(), c, client, func(_ context.Context, _, _ string, _ bool, body string) error {
				sends++
				if !strings.Contains(body, "当前Agent：") || strings.Contains(body, "思考强度：上游未提供") {
					t.Fatal("concealed state read error")
				}
				if kind != "timeout" && !strings.Contains(body, "5小时 90.0%") {
					t.Fatal("state failure discarded independent quota")
				}
				return nil
			})
			if err != nil {
				t.Fatal(err)
			}
			defer f.Close()
			start := time.Now()
			if err = f.Deliver(t.Context(), d); err != nil {
				t.Fatal(err)
			}
			if time.Since(start) > 3*time.Second {
				t.Fatal("optional queries did not share one bounded budget")
			}
			if err = f.Deliver(t.Context(), d); err != nil || queries != 2 || sends != 1 || client.submissions != 0 {
				t.Fatal("replayed state/model work", err, queries, sends)
			}
		})
	}
}

func TestLongReplyUsageFreezesBeforeSendAndSurvivesRestart(t *testing.T) {
	c := configuration(filepath.Join(t.TempDir(), "front"))
	task := usageTask(c)
	d := usageDelivery(task, strings.Repeat("答", longReplyRunes))
	cl := &managedClient{fakeClient: fakeClient{task: task}}
	queries, sends := 0, 0
	cl.manage = func(op p.AgentOperation) (p.AgentResponse, error) {
		queries++
		if op.Action == "status" {
			return p.AgentResponse{Version: p.AgentVersion, Data: json.RawMessage(`{"next_model":{"model":"fixture-model","effort":"medium"}}`)}, nil
		}
		if op.Action != "usage" || op.Origin != task.Request.Origin || op.Target != task.Request.Target || op.Workspace != task.Request.Workspace || op.Session != task.Request.Session || op.ID != p.Key("result-usage", c.ID, d.ID) || string(op.Arguments) != "{}" {
			t.Fatal("quota read escaped original task scope")
		}
		// Management's latest task usage must never replace this delivery's usage.
		return p.AgentResponse{Version: p.AgentVersion, Data: json.RawMessage(`{"rate_limits_available":true,"native":{"rateLimits":{"primary":{"usedPercent":17.5,"windowDurationMins":300},"secondary":{"usedPercent":40,"windowDurationMins":10080}}},"usage":{"inputTokens":999999999}}`)}, nil
	}
	var bodies, uuids []string
	transport := func(_ context.Context, _, uuid string, _ bool, raw string) error {
		sends++
		bodies = append(bodies, raw)
		uuids = append(uuids, uuid)
		if sends == 1 {
			return p.ErrUnavailable
		}
		return nil
	}
	f, err := Open(t.Context(), c, cl, transport)
	if err != nil {
		t.Fatal(err)
	}
	if err = f.Deliver(t.Context(), d); !errors.Is(err, p.ErrUnavailable) {
		t.Fatal(err)
	}
	if queries != 2 || !strings.Contains(bodies[0], "会话累计") || !strings.Contains(bodies[0], "12,345") || !strings.Contains(bodies[0], "最近请求") || !strings.Contains(bodies[0], "5小时 82.5%") || !strings.Contains(bodies[0], "7天 60.0%") || strings.Contains(bodies[0], "999999999") || strings.Contains(bodies[0], "background_style") {
		t.Fatal("missing, misattributed or colored accounting")
	}
	_ = f.Close()
	f, err = Open(t.Context(), c, cl, transport)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	cl.manage = func(p.AgentOperation) (p.AgentResponse, error) {
		t.Fatal("recovery re-queried changing quota")
		return p.AgentResponse{}, p.ErrUnavailable
	}
	if err = f.Deliver(t.Context(), d); err != nil {
		t.Fatal(err)
	}
	if bodies[0] != bodies[1] || uuids[0] != uuids[1] {
		t.Fatal("accounting changed uncertain delivery body or UUID")
	}
	if err = f.Deliver(t.Context(), d); err != nil || sends != 2 || cl.submissions != 0 {
		t.Fatal("recovery resent acknowledged result or executed work", err)
	}
	// Even another authorized caller cannot claim the same delivery snapshot.
	other := f.config.Routes[0]
	other.Origin.Actor = "other-authorized-user"
	f.config.Routes = append(f.config.Routes, other)
	cl.task.Request.Origin = other.Origin
	d.Origin = other.Origin
	if err = f.Deliver(t.Context(), d); !errors.Is(err, p.ErrConflict) || sends != 2 {
		t.Fatal("foreign scope reused frozen quota", err)
	}
}

func TestUsageFooterDoesNotChangeSystemOrAlreadyAttemptedResults(t *testing.T) {
	for _, tc := range []struct {
		name, source  string
		size, version int
	}{{"program", "system", longReplyRunes, 0}, {"already-attempted-short", "model", 8, 10}, {"already-attempted-plain", "model", longReplyRunes, 10}, {"already-attempted-colored", "model", longReplyRunes, 7}} {
		t.Run(tc.name, func(t *testing.T) {
			c := configuration(filepath.Join(t.TempDir(), "front"))
			task := usageTask(c)
			d := usageDelivery(task, strings.Repeat("答", tc.size))
			d.Result.OutputSource = tc.source
			cl := &managedClient{fakeClient: fakeClient{task: task}, manage: func(p.AgentOperation) (p.AgentResponse, error) {
				t.Fatal("unexpected optional query")
				return p.AgentResponse{}, p.ErrUnavailable
			}}
			sends := 0
			f, err := Open(t.Context(), c, cl, func(_ context.Context, _, _ string, _ bool, raw string) error {
				sends++
				if strings.Contains(raw, "HB 统计") {
					t.Fatal("retroactively appended accounting")
				}
				return nil
			})
			if err != nil {
				t.Fatal(err)
			}
			defer f.Close()
			if tc.version > 0 {
				text := strings.Repeat("答", tc.size)
				if tc.version <= 8 {
					text = "任务：task\n状态：succeeded\n" + text
				}
				raw := renderMessageCard(text, tc.version)
				_, err = f.db.Exec("INSERT INTO hb_feishu_sent(id,fingerprint,first_attempt,render_version) VALUES(?,?,?,?)", p.Key("result:"+d.ID, "0")[:32], p.Key("anchor", "true", raw), time.Now().UnixMilli(), tc.version)
				if err != nil {
					t.Fatal(err)
				}
			}
			if err = f.Deliver(t.Context(), d); err != nil || sends != 1 {
				t.Fatal(err, sends)
			}
		})
	}
}

type quotaContextClient struct {
	fakeClient
	query func(context.Context, p.AgentOperation) (p.AgentResponse, error)
}

func (c *quotaContextClient) Manage(ctx context.Context, op p.AgentOperation, _ string) (p.AgentResponse, error) {
	return c.query(ctx, op)
}

func TestOptionalQuotaFailureAndInterruptedSnapshotNeverBlockOrReplayResult(t *testing.T) {
	for _, kind := range []string{"offline", "unsupported", "malformed", "timeout", "interrupted-snapshot"} {
		t.Run(kind, func(t *testing.T) {
			c := configuration(filepath.Join(t.TempDir(), "front"))
			task := usageTask(c)
			d := usageDelivery(task, strings.Repeat("答", longReplyRunes))
			cl := &quotaContextClient{fakeClient: fakeClient{task: task}}
			queries, sends := 0, 0
			var f *Frontend
			cl.query = func(ctx context.Context, op p.AgentOperation) (p.AgentResponse, error) {
				if op.Action == "status" || op.Action == "usage" {
					if op.WorkspacePath != task.Request.WorkspacePath {
						t.Fatalf("footer %s path = %q, want %q", op.Action, op.WorkspacePath, task.Request.WorkspacePath)
					}
				}
				if op.Action == "status" {
					return p.AgentResponse{Version: p.AgentVersion, Data: json.RawMessage(`{"next_model":{"model":"fixture-model"}}`)}, nil
				}
				queries++
				switch kind {
				case "unsupported":
					return p.AgentResponse{}, p.ErrUnsupported
				case "malformed":
					return p.AgentResponse{Version: p.AgentVersion, Data: json.RawMessage(`{"bad":"shape"}`)}, nil
				case "timeout":
					deadline, ok := ctx.Deadline()
					if !ok || time.Until(deadline) > 2*time.Second {
						t.Fatal("quota query unbounded")
					}
					<-ctx.Done()
					return p.AgentResponse{}, ctx.Err()
				case "interrupted-snapshot":
					_ = f.db.Close()
				}
				return p.AgentResponse{}, p.ErrUnavailable
			}
			transport := func(_ context.Context, _, _ string, _ bool, raw string) error {
				sends++
				if !strings.Contains(raw, "HB 统计") || !strings.Contains(raw, "剩余额度") {
					t.Fatal("missing fallback accounting")
				}
				return nil
			}
			var err error
			f, err = Open(t.Context(), c, cl, transport)
			if err != nil {
				t.Fatal(err)
			}
			err = f.Deliver(t.Context(), d)
			if kind == "interrupted-snapshot" {
				if err == nil || sends != 0 {
					t.Fatal("sent before snapshot persisted")
				}
			} else if err != nil || sends != 1 {
				t.Fatal("optional query blocked actual result", err)
			}
			_ = f.Close()
			f, err = Open(t.Context(), c, cl, transport)
			if err != nil {
				t.Fatal(err)
			}
			defer f.Close()
			if err = f.Deliver(t.Context(), d); err != nil || sends != 1 || queries != 1 || cl.submissions != 0 {
				t.Fatal("fresh caller replayed query/model or lost original result", err, sends, queries)
			}
		})
	}
}

func TestTokenAndQuotaFootersDoNotInventOrCombineCounters(t *testing.T) {
	for _, tc := range []struct{ raw, want string }{{`{}`, "上游未提供"}, {`{"inputTokens":0,"outputTokens":0}`, "输入 0 / 输出 0"}, {`{"inputTokens":7000,"outputTokens":3000}`, "输入 7,000 / 输出 3,000"}, {`{"total":{"totalTokens":100,"inputTokens":90,"outputTokens":10,"cachedInputTokens":80}}`, "合计 100 / 输入 90 / 输出 10 / 缓存命中 80"}, {`{"inputTokens":null,"outputTokens":-1}`, "上游未提供"}} {
		got := tokenFooter(json.RawMessage(tc.raw))
		if !strings.Contains(got, tc.want) {
			t.Fatal("incorrect token accounting", got)
		}
	}
	now := time.Unix(2000000000, 0)
	for _, tc := range []struct{ raw, want string }{{`{"rate_limits_available":true,"native":{"rateLimits":{"primary":{}}}}`, "未提供有效窗口"}, {`{"rate_limits_available":true,"native":{"rateLimits":{"primary":{"usedPercent":101}}}}`, "主窗口 0.0%"}, {`{"rate_limits_available":true,"native":{"rateLimits":{"primary":{"usedPercent":-1}}}}`, "未提供有效窗口"}, {`{"rate_limits_available":true,"native":{"rateLimits":{"primary":{"usedPercent":0,"resetsAt":1900000000}}}}`, "未提供有效窗口"}, {`{"rate_limits_available":true,"native":{"rateLimits":{"primary":{"usedPercent":90}},"rateLimitsByLimitId":{"bucket-b":{"primary":{"usedPercent":20,"windowDurationMins":60}},"bucket-a":{"primary":{"usedPercent":30,"windowDurationMins":300}}}}}`, "bucket-a 5小时 70.0% · bucket-b 1小时 80.0%"}} {
		got := quotaFooter(json.RawMessage(tc.raw), now)
		if !strings.Contains(got, tc.want) {
			t.Fatal("invalid quota snapshot", got)
		}
	}
}

func TestSplitLongReplyPlacesOneFooterAfterCodeAndSkipsDeliveredChunks(t *testing.T) {
	c := configuration(filepath.Join(t.TempDir(), "front"))
	task := usageTask(c)
	d := usageDelivery(task, "```go\n"+strings.Repeat("println(\"test\")\n", 2000))
	cl := &managedClient{fakeClient: fakeClient{task: task}}
	queries := 0
	cl.manage = func(p.AgentOperation) (p.AgentResponse, error) { queries++; return p.AgentResponse{}, p.ErrUnsupported }
	var sent []string
	var ids []string
	fail := true
	transport := func(_ context.Context, _, uuid string, _ bool, raw string) error {
		sent = append(sent, raw)
		ids = append(ids, uuid)
		if fail && len(sent) == 2 {
			return p.ErrUnavailable
		}
		return nil
	}
	f, err := Open(t.Context(), c, cl, transport)
	if err != nil {
		t.Fatal(err)
	}
	if err = f.Deliver(t.Context(), d); !errors.Is(err, p.ErrUnavailable) {
		t.Fatal(err)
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
	if ids[0] == ids[2] || ids[1] != ids[2] || sent[1] != sent[2] || queries != 2 || cl.submissions != 0 {
		t.Fatal("split recovery repeated a delivered chunk or query")
	}
	count := 0
	for _, raw := range sent {
		count += strings.Count(raw, "HB 统计")
	}
	if count != 1 || !strings.Contains(sent[len(sent)-1], "HB 统计") {
		t.Fatal("footer was repeated or not last")
	}
	var frozen string
	if err = f.db.QueryRow("SELECT text FROM hb_feishu_result_messages WHERE id=?", d.ID).Scan(&frozen); err != nil {
		t.Fatal(err)
	}
	position := strings.LastIndex(frozen, "HB 统计")
	if position < 0 || updateFence(fenceState{}, frozen[:position]).marker != "" {
		t.Fatal("accounting rendered inside unfinished model code")
	}
}

func TestQuotaObservationRendersWithoutInventingLiveBalance(t *testing.T) {
	now := time.Unix(1795950274, 0)
	quota := json.RawMessage(`{"provider":"antigravity-worker-example","state":"exhausted","observed_at":1795950274,"reset_at":1796470337,"detail":"RESOURCE_EXHAUSTED (code 429)"}`)
	raw := json.RawMessage(`{"quota":` + string(quota) + `,"rate_limits_available":false}`)
	footer := quotaFooter(raw, now)
	if !strings.Contains(footer, "额度已用尽") || !strings.Contains(footer, "实时余额") {
		t.Fatalf("quota footer = %q", footer)
	}
	usage := renderUsage(map[string]json.RawMessage{"quota": quota, "rate_limits_available": json.RawMessage(`false`)})
	if !strings.Contains(usage, "额度已用尽") || !strings.Contains(usage, "未推算额度") || !strings.Contains(usage, "实时余额") {
		t.Fatalf("usage = %q", usage)
	}
}
