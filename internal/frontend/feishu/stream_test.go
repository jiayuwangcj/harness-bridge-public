package feishu

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	p "github.com/jiayuwangcj/harness-bridge-public/pkg/protocol"
)

type previewFake struct {
	calls        []previewOperation
	cards, sends int
	fail         string
	texts        []string
}

func (s *previewFake) record(kind, text, uuid string, seq int) error {
	s.calls = append(s.calls, previewOperation{Kind: kind, Text: text, UUID: uuid, Sequence: seq})
	if s.fail == kind {
		return p.ErrUnavailable
	}
	return nil
}
func (s *previewFake) Create(_ context.Context, text string) (string, error) {
	s.cards++
	err := s.record("create", text, "", 0)
	if err != nil {
		return "", err
	}
	s.texts = append(s.texts, text)
	return "owned-card", nil
}
func (s *previewFake) Send(_ context.Context, t p.Task, card, uuid string) (string, error) {
	s.sends++
	if card != "owned-card" || t.Request.RequestID != "anchor" {
		return "", p.ErrForbidden
	}
	err := s.record("send", "", uuid, 0)
	if err != nil {
		return "", err
	}
	return "owned-message", nil
}
func (s *previewFake) Update(_ context.Context, card, text string, seq int, uuid string) error {
	if card != "owned-card" {
		return p.ErrForbidden
	}
	if err := s.record("update", text, uuid, seq); err != nil {
		return err
	}
	s.texts = append(s.texts, text)
	return nil
}
func (s *previewFake) Close(_ context.Context, card string, seq int, uuid string) error {
	if card != "owned-card" {
		return p.ErrForbidden
	}
	return s.record("close", "", uuid, seq)
}
func previewFixture(t *testing.T) (Config, *lifecycleClient, *Frontend, *previewFake) {
	t.Helper()
	c, cl, initial := lifecycleFixture(t, "running")
	cl.events[0].Result = &p.Result{OutputSource: "model", Phase: "running", Preview: &p.TextPreview{Text: "第一行\n**正文**"}}
	cl.task.Result = cl.events[0].Result
	f := openLifecycle(t, c, cl, nil)
	sender := new(previewFake)
	f.preview = sender
	if err := f.trackTask(t.Context(), initial); err != nil {
		t.Fatal(err)
	}
	if err := f.ProgressOnce(t.Context()); err != nil {
		t.Fatal(err)
	}
	return c, cl, f, sender
}
func previewState(t *testing.T, f *Frontend) previewEvidence {
	t.Helper()
	var raw string
	var e previewEvidence
	if err := f.db.QueryRow("SELECT evidence FROM hb_feishu_previews WHERE task_id='task'").Scan(&raw); err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal([]byte(raw), &e); err != nil {
		t.Fatal(err)
	}
	return e
}
func previewTick(t *testing.T, f *Frontend) {
	t.Helper()
	e := previewState(t, f)
	e.LastCall = 0
	if err := f.savePreview(t.Context(), "task", e); err != nil {
		t.Fatal(err)
	}
	if err := f.StreamsOnce(t.Context()); err != nil {
		t.Fatal(err)
	}
}
func previewEvent(t *testing.T, f *Frontend, cl *lifecycleClient, result *p.Result, state p.State) {
	t.Helper()
	cl.task.Sequence++
	cl.task.State = state
	cl.task.Result = result
	cl.events = append(cl.events, p.Event{TaskID: cl.task.ID, Attempt: cl.task.Attempt, Sequence: cl.task.Sequence, State: state, Result: result})
	if err := f.ProgressOnce(t.Context()); err != nil {
		t.Fatal(err)
	}
}
func TestStreamingCoalescesSnapshotsClosesAndKeepsFinalSummary(t *testing.T) {
	_, cl, f, s := previewFixture(t)
	var finalBodies []string
	f.reply = func(_ context.Context, to, uuid string, thread bool, body string) error {
		finalBodies = append(finalBodies, body)
		return nil
	}
	previewTick(t, f)
	previewTick(t, f)
	for i := 0; i < 30; i++ {
		previewEvent(t, f, cl, &p.Result{OutputSource: "model", Phase: "running", Preview: &p.TextPreview{Text: fmt.Sprintf("第一行\n**正文**\n第%d步", i)}}, p.Running)
	}
	if len(s.calls) != 2 || s.cards != 1 || s.sends != 1 {
		t.Fatal("delta became an independent message")
	}
	previewTick(t, f)
	if !strings.Contains(s.texts[len(s.texts)-1], "第29步") {
		t.Fatal("latest snapshot missing")
	}
	result := &p.Result{OutputSource: "model", Output: json.RawMessage(`{"text":"最终总结\n**完整结论**"}`)}
	previewEvent(t, f, cl, result, p.Succeeded)
	s.fail = "close"
	if err := f.StreamsOnce(t.Context()); !errors.Is(err, p.ErrUnavailable) {
		t.Fatal(err)
	}
	d := p.Delivery{ID: "final", TaskID: cl.task.ID, Origin: cl.task.Request.Origin, State: p.Succeeded, Result: result}
	if err := f.Deliver(t.Context(), d); err != nil {
		t.Fatal(err)
	}
	if len(finalBodies) != 1 || !strings.Contains(finalBodies[0], "最终总结") || !strings.Contains(finalBodies[0], "完整结论") || strings.Contains(finalBodies[0], "第29步") {
		t.Fatal("summary affected by preview", finalBodies)
	}
	before := len(s.calls)
	if err := f.StreamsOnce(t.Context()); err != nil {
		t.Fatal(err)
	}
	if len(s.calls) != before {
		t.Fatal("unknown close blindly replayed")
	}
	s.fail = ""
	if err := f.streamTask(t.Context(), "task", true); err != nil {
		t.Fatal(err)
	}
	if previewState(t, f).Phase != "closed" || s.cards != 1 || s.sends != 1 || cl.submissions != 0 || cl.controls != 0 {
		t.Fatal("bad recovery")
	}
	if s.calls[len(s.calls)-1].UUID != s.calls[len(s.calls)-2].UUID {
		t.Fatal("recovery lost operation identity")
	}
}
func TestStreamingRestartNewCallerRecoversOriginalSendWithoutNewCard(t *testing.T) {
	c, cl, f, s := previewFixture(t)
	previewTick(t, f)
	s.fail = "send"
	e := previewState(t, f)
	e.LastCall = 0
	if err := f.savePreview(t.Context(), "task", e); err != nil {
		t.Fatal(err)
	}
	if err := f.StreamsOnce(t.Context()); !errors.Is(err, p.ErrUnavailable) {
		t.Fatal(err)
	}
	first := s.calls[len(s.calls)-1]
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}
	f = openLifecycle(t, c, cl, nil)
	f.preview = s
	if err := f.StreamsOnce(t.Context()); err != nil {
		t.Fatal(err)
	}
	if len(s.calls) != 2 {
		t.Fatal("restart replayed uncertain send")
	}
	s.fail = ""
	if err := f.streamTask(t.Context(), "task", true); err != nil {
		t.Fatal(err)
	}
	last := s.calls[len(s.calls)-1]
	if s.cards != 1 || last.UUID != first.UUID || last.Kind != "send" || cl.submissions != 0 {
		t.Fatal("new caller changed original send")
	}
}
func TestStreamingUnknownCreateNeverCreatesAnotherCard(t *testing.T) {
	c, cl, f, s := previewFixture(t)
	s.fail = "create"
	if err := f.StreamsOnce(t.Context()); !errors.Is(err, p.ErrUnavailable) {
		t.Fatal(err)
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}
	f = openLifecycle(t, c, cl, nil)
	f.preview = s
	s.fail = ""
	for range 3 {
		if err := f.streamTask(t.Context(), "task", true); err != nil {
			t.Fatal(err)
		}
	}
	if s.cards != 1 || s.sends != 0 || previewState(t, f).Pending.Kind != "create" {
		t.Fatal("uncertain creation replayed")
	}
}
func TestStreamingUnknownUpdateRecoveryAndScopeProtection(t *testing.T) {
	_, cl, f, s := previewFixture(t)
	previewTick(t, f)
	previewTick(t, f)
	previewEvent(t, f, cl, &p.Result{OutputSource: "model", Phase: "running", Preview: &p.TextPreview{Text: "更新正文"}}, p.Running)
	s.fail = "update"
	e := previewState(t, f)
	e.LastCall = 0
	if err := f.savePreview(t.Context(), "task", e); err != nil {
		t.Fatal(err)
	}
	if err := f.StreamsOnce(t.Context()); !errors.Is(err, p.ErrUnavailable) {
		t.Fatal(err)
	}
	first := s.calls[len(s.calls)-1]
	s.fail = ""
	original := cl.task.Request
	for _, change := range []func(*p.Request){func(r *p.Request) { r.Origin.Actor = "foreign" }, func(r *p.Request) { r.Origin.App = "foreign" }, func(r *p.Request) { r.WorkspacePath = "/different" }, func(r *p.Request) { r.Session = "different" }, func(r *p.Request) { r.Target.Provider = "different" }} {
		change(&cl.task.Request)
		if err := f.streamTask(t.Context(), "task", true); !errors.Is(err, p.ErrForbidden) {
			t.Fatal("scope escaped", err)
		}
		cl.task.Request = original
	}
	if err := f.streamTask(t.Context(), "task", true); err != nil {
		t.Fatal(err)
	}
	last := s.calls[len(s.calls)-1]
	if last.UUID != first.UUID || last.Sequence != first.Sequence || last.Text != first.Text {
		t.Fatal("recovery mutated frozen update")
	}
	if s.cards != 1 || s.sends != 1 || cl.submissions != 0 {
		t.Fatal("recovery replayed model/card")
	}
}
func TestStreamingFastTerminalDoesNotSendPreviewAndCCCommentaryAccumulates(t *testing.T) {
	_, cl, f, s := previewFixture(t)
	previewEvent(t, f, cl, &p.Result{OutputSource: "model", Phase: "running", Progress: "已确认的工具前说明。"}, p.Running)
	var text string
	if err := f.db.QueryRow("SELECT text FROM hb_feishu_previews WHERE task_id='task'").Scan(&text); err != nil {
		t.Fatal(err)
	}
	if text != "第一行\n**正文**\n\n已确认的工具前说明。" {
		t.Fatal(text)
	}
	previewEvent(t, f, cl, &p.Result{OutputSource: "model", Output: json.RawMessage(`{"text":"summary"}`)}, p.Succeeded)
	if err := f.StreamsOnce(t.Context()); err != nil {
		t.Fatal(err)
	}
	if len(s.calls) != 0 || previewState(t, f).Phase != "closed" {
		t.Fatal("fast terminal sent a redundant preview")
	}
}
func TestStreamingTimeoutClosesKnownCard(t *testing.T) {
	_, _, f, s := previewFixture(t)
	previewTick(t, f)
	previewTick(t, f)
	e := previewState(t, f)
	e.Started = time.Now().Add(-9 * time.Minute).UnixMilli()
	if err := f.savePreview(t.Context(), "task", e); err != nil {
		t.Fatal(err)
	}
	if err := f.StreamsOnce(t.Context()); err != nil {
		t.Fatal(err)
	}
	if previewState(t, f).Phase != "closed" || s.calls[len(s.calls)-1].Kind != "close" {
		t.Fatal("expired streaming card left open")
	}
}

func TestStreamingExpiredSendRequiresReadbackAndRejectedCreateCanRecover(t *testing.T) {
	_, _, f, s := previewFixture(t)
	previewTick(t, f)
	e := previewState(t, f)
	e.Pending = &previewOperation{Kind: "send", UUID: "original-send", Created: time.Now().Add(-time.Hour).UnixMilli()}
	e.Phase = "blocked"
	if err := f.savePreview(t.Context(), "task", e); err != nil {
		t.Fatal(err)
	}
	if err := f.streamTask(t.Context(), "task", true); err != nil {
		t.Fatal(err)
	}
	if len(s.calls) != 1 {
		t.Fatal("expired send replayed")
	}
	e = previewEvidence{Phase: "blocked", Rejected: true, Pending: &previewOperation{Kind: "create", Text: "original", Created: time.Now().UnixMilli()}}
	if err := f.savePreview(t.Context(), "task", e); err != nil {
		t.Fatal(err)
	}
	if err := f.streamTask(t.Context(), "task", true); err != nil {
		t.Fatal(err)
	}
	if previewState(t, f).Card != "owned-card" || s.cards != 2 || s.texts[len(s.texts)-1] != "original" {
		t.Fatal("definite rejection could not recover original create")
	}
}
