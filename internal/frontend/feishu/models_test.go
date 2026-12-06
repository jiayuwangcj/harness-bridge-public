package feishu

import (
	"context"
	"encoding/json"
	"fmt"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/jiayuwangcj/harness-bridge-public/pkg/modelcatalog"
	"github.com/jiayuwangcj/harness-bridge-public/pkg/port"
	p "github.com/jiayuwangcj/harness-bridge-public/pkg/protocol"
)

func testModelCatalog() modelcatalog.Catalog {
	c := modelcatalog.Catalog{Version: modelcatalog.Version, Source: "native_catalog", Selectable: true, Models: []modelcatalog.Entry{}}
	for _, name := range []string{"gpt-8.1-sun", "gpt-8.2-sun", "model-c", "model-d", "model-e", "model-f", "model-g", "model-h"} {
		c.Models = append(c.Models, modelcatalog.Entry{Model: name, DefaultEffort: "medium", Efforts: []modelcatalog.Effort{{Effort: "medium"}, {Effort: "high"}}})
	}
	return c
}
func modelTestFrontend(t *testing.T, manage func(p.AgentOperation) (p.AgentResponse, error)) (Config, *Frontend, *managedClient, Inbound) {
	t.Helper()
	c := configuration(filepath.Join(t.TempDir(), "front"))
	c.CardActions = true
	cl := &managedClient{manage: manage}
	f, err := Open(t.Context(), c, cl, func(context.Context, string, string, bool, string) error { return nil })
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { f.Close() })
	f.selectionSender = func(context.Context, string, string, string, bool, string) (string, error) {
		return "owned-notice", nil
	}
	in, err := f.Normalize(event(t, "model-menu", "/models"))
	if err != nil {
		t.Fatal(err)
	}
	return c, f, cl, in
}
func modelResponse(v any) p.AgentResponse {
	raw, _ := json.Marshal(v)
	return p.AgentResponse{Version: p.AgentVersion, Data: raw}
}
func clickModelOption(t *testing.T, f *Frontend, c Config, in Inbound, prefix, eventID string) {
	t.Helper()
	for range 3 {
		if err := f.ReceiptOnce(t.Context()); err != nil {
			t.Fatal(err)
		}
	}
	var id, data string
	if err := f.db.QueryRow("SELECT id,data FROM hb_feishu_notices ORDER BY rowid DESC LIMIT 1").Scan(&id, &data); err != nil {
		t.Fatal(err)
	}
	var options []noticeOption
	if json.Unmarshal([]byte(data), &options) != nil {
		t.Fatal("bad frozen model choices")
	}
	for i, option := range options {
		if strings.HasPrefix(option.Action.Command, prefix) {
			if _, err := f.AcceptCard(t.Context(), noticeClick(t, c, in, id, fmt.Sprint(i), eventID)); err != nil {
				t.Fatal(err)
			}
			if err := f.ModelsOnce(t.Context()); err != nil {
				t.Fatal(err)
			}
			return
		}
	}
	t.Fatal("offered action missing", prefix)
}
func TestModelButtonsSearchChooseEffortAndDeduplicateMutation(t *testing.T) {
	mutations := 0
	var changed p.ModelSelection
	c, f, cl, in := modelTestFrontend(t, func(op p.AgentOperation) (p.AgentResponse, error) {
		if op.Action == "models" {
			return modelResponse(testModelCatalog()), nil
		}
		if op.Action == "model" {
			var args struct {
				Model, Effort string
				Exact         bool
			}
			_ = json.Unmarshal(op.Arguments, &args)
			if args.Model != "" {
				mutations++
				changed = p.ModelSelection{Model: args.Model, Effort: args.Effort}
				if !args.Exact {
					t.Fatal("offer may be reinterpreted")
				}
			}
			return modelResponse(map[string]any{"next_model": changed}), nil
		}
		return p.AgentResponse{}, p.ErrUnsupported
	})
	if err := f.Accept(t.Context(), event(t, "directory", "/models 8.2")); err != nil {
		t.Fatal(err)
	}
	if err := f.ModelsOnce(t.Context()); err != nil {
		t.Fatal(err)
	}
	var card string
	_ = f.db.QueryRow("SELECT card FROM hb_feishu_notices ORDER BY rowid DESC LIMIT 1").Scan(&card)
	if strings.Contains(card, "gpt-8.1-sun") || strings.Contains(card, "/models") || !strings.Contains(card, "gpt-8.2-sun") {
		t.Fatal("search or opaque callback broken")
	}
	clickModelOption(t, f, c, in, "/models select ", "select")
	if mutations != 0 {
		t.Fatal("model was saved before effort choice")
	}
	var id, data string
	_ = f.db.QueryRow("SELECT id,data FROM hb_feishu_notices ORDER BY rowid DESC LIMIT 1").Scan(&id, &data)
	for range 3 {
		if err := f.ReceiptOnce(t.Context()); err != nil {
			t.Fatal(err)
		}
	}
	var options []noticeOption
	_ = json.Unmarshal([]byte(data), &options)
	for i, option := range options {
		if option.Action.Label == "high" {
			for _, eventID := range []string{"first", "first", "different-event"} {
				if _, err := f.AcceptCard(t.Context(), noticeClick(t, c, in, id, fmt.Sprint(i), eventID)); err != nil {
					t.Fatal(err)
				}
			}
		}
	}
	for range 3 {
		if err := f.ModelsOnce(t.Context()); err != nil {
			t.Fatal(err)
		}
	}
	if mutations != 1 || changed.Model != "gpt-8.2-sun" || changed.Effort != "high" || cl.submissions != 0 {
		t.Fatal("duplicate/wrong model selection", mutations, changed)
	}
}
func TestAmbiguousAndInvalidModelChoicesNeverMutate(t *testing.T) {
	for _, command := range []string{"/model sun high", "/model 8.2 sun max", "/model 8.9 sun high", "/models absent"} {
		t.Run(command, func(t *testing.T) {
			mutations := 0
			_, f, cl, _ := modelTestFrontend(t, func(op p.AgentOperation) (p.AgentResponse, error) {
				if op.Action == "models" {
					return modelResponse(testModelCatalog()), nil
				}
				mutations++
				return p.AgentResponse{}, p.ErrInvalid
			})
			if err := f.Accept(t.Context(), event(t, "selection", command)); err != nil {
				t.Fatal(err)
			}
			if err := f.ModelsOnce(t.Context()); err != nil {
				t.Fatal(err)
			}
			if mutations != 0 || cl.submissions != 0 {
				t.Fatal("invalid selection submitted work")
			}
		})
	}
}
func TestModelMutationLostResponseFreshCallerOnlyReadsCurrentChoice(t *testing.T) {
	mutations, reads := 0, 0
	current := p.ModelSelection{Model: "gpt-8.1-sun"}
	c, f, _, _ := modelTestFrontend(t, func(op p.AgentOperation) (p.AgentResponse, error) {
		if op.Action == "models" {
			return modelResponse(testModelCatalog()), nil
		}
		var args p.ModelSelection
		_ = json.Unmarshal(op.Arguments, &args)
		if args.Model != "" {
			mutations++
			current = args
			return p.AgentResponse{}, p.ErrUnavailable
		}
		reads++
		return modelResponse(map[string]any{"next_model": current}), nil
	})
	if err := f.Accept(t.Context(), event(t, "change", "/model 8.2 sun high")); err != nil {
		t.Fatal(err)
	}
	if err := f.ModelsOnce(t.Context()); err != nil {
		t.Fatal(err)
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}
	cl := &managedClient{manage: func(op p.AgentOperation) (p.AgentResponse, error) {
		var args p.ModelSelection
		_ = json.Unmarshal(op.Arguments, &args)
		if args.Model != "" {
			t.Fatal("recovery repeated a mutation")
		}
		reads++
		return modelResponse(map[string]any{"next_model": current}), nil
	}}
	fresh, err := Open(t.Context(), c, cl, func(context.Context, string, string, bool, string) error { return nil })
	if err != nil {
		t.Fatal(err)
	}
	defer fresh.Close()
	if err = fresh.Accept(t.Context(), event(t, "inspect", "/model")); err != nil {
		t.Fatal(err)
	}
	if err = fresh.ModelsOnce(t.Context()); err != nil {
		t.Fatal(err)
	}
	if mutations != 1 || reads != 1 || current.Model != "gpt-8.2-sun" {
		t.Fatal("recovery lost saved setting")
	}
}
func TestSlowModelDirectoryDoesNotBlockStopOrNaturalIngress(t *testing.T) {
	started, release := make(chan struct{}), make(chan struct{})
	_, f, cl, in := modelTestFrontend(t, func(op p.AgentOperation) (p.AgentResponse, error) {
		if op.Action == "models" {
			close(started)
			<-release
			return modelResponse(testModelCatalog()), nil
		}
		if op.Action == "ps" {
			return modelResponse([]p.Task{{ID: "active", Attempt: "attempt", Request: inRequestForTest(op), State: p.Running}}), nil
		}
		return p.AgentResponse{}, p.ErrUnsupported
	})
	cl.task = p.Task{ID: "active", Attempt: "attempt", Request: in.Request, State: p.Running}
	if err := f.Accept(t.Context(), event(t, "slow", "/models")); err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() { done <- f.ModelsOnce(t.Context()) }()
	<-started
	defer func() {
		close(release)
		if err := <-done; err != nil {
			t.Error(err)
		}
	}()
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	if err := f.Accept(ctx, event(t, "new-direction", "补充一个自然语言要求")); err != nil {
		t.Fatal(err)
	}
	if err := f.Accept(ctx, event(t, "stop-now", "/stop")); err != nil {
		t.Fatal(err)
	}
	if err := f.ControlOnce(ctx); err != nil || cl.controls != 1 {
		t.Fatal("slow model listing blocked stop", err)
	}
}
func inRequestForTest(op p.AgentOperation) p.Request {
	return p.Request{Origin: op.Origin, Target: op.Target, Workspace: op.Workspace, WorkspacePath: op.WorkspacePath, Session: op.Session}
}

func TestModelMenuLostSendRestartUsesFrozenPayloadAndNoNewCatalogRead(t *testing.T) {
	reads := 0
	c, f, cl, _ := modelTestFrontend(t, func(op p.AgentOperation) (p.AgentResponse, error) {
		reads++
		return modelResponse(testModelCatalog()), nil
	})
	var cards, uuids []string
	f.selectionSender = func(_ context.Context, _, _, uuid string, _ bool, card string) (string, error) {
		cards = append(cards, card)
		uuids = append(uuids, uuid)
		return "", p.ErrUnavailable
	}
	if err := f.Accept(t.Context(), event(t, "menu", "/models")); err != nil {
		t.Fatal(err)
	}
	if err := f.ModelsOnce(t.Context()); err != nil {
		t.Fatal(err)
	}
	if err := f.ReceiptOnce(t.Context()); err == nil {
		t.Fatal("unknown send reported success")
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}
	cl.manage = func(p.AgentOperation) (p.AgentResponse, error) {
		t.Fatal("delivery recovery queried catalog or changed model")
		return p.AgentResponse{}, p.ErrUnavailable
	}
	fresh, err := Open(t.Context(), c, cl, func(context.Context, string, string, bool, string) error { return nil })
	if err != nil {
		t.Fatal(err)
	}
	defer fresh.Close()
	fresh.selectionSender = func(_ context.Context, _, _, uuid string, _ bool, card string) (string, error) {
		cards = append(cards, card)
		uuids = append(uuids, uuid)
		return "owned-notice", nil
	}
	if err = fresh.ReceiptOnce(t.Context()); err != nil {
		t.Fatal(err)
	}
	if len(cards) != 2 || cards[0] != cards[1] || uuids[0] != uuids[1] || reads != 1 {
		t.Fatal("lost-send recovery changed frozen directory card")
	}
}
func TestModelCardScopeExpiryAndQueuedScopeChangeRejectMutation(t *testing.T) {
	for _, scenario := range []string{"actor", "tenant", "app", "chat", "message", "expired", "queued_workspace", "queued_target"} {
		t.Run(scenario, func(t *testing.T) {
			mutations := 0
			c, f, _, in := modelTestFrontend(t, func(op p.AgentOperation) (p.AgentResponse, error) {
				mutations++
				return modelResponse(map[string]any{"next_model": p.ModelSelection{Model: "gpt-8.2-sun"}}), nil
			})
			command := "/model @" + modelToken(modelOffer{Selection: p.ModelSelection{Model: "gpt-8.2-sun", Effort: "high"}, Exact: true})
			if err := f.finishChoices(t.Context(), "model-card", in, "选择模型", noticeAction{Label: "high", Command: command}); err != nil {
				t.Fatal(err)
			}
			if err := f.ReceiptOnce(t.Context()); err != nil {
				t.Fatal(err)
			}
			e := noticeClick(t, c, in, "model-card", "0", "click")
			switch scenario {
			case "actor":
				e.Event.Operator.OpenID = "other-actor"
			case "tenant":
				e.EventV2Base.Header.TenantKey = "other-tenant"
			case "app":
				e.EventV2Base.Header.AppID = "other-app"
			case "chat":
				e.Event.Context.OpenChatID = "other-chat"
			case "message":
				e.Event.Context.OpenMessageID = "other-message"
			case "expired":
				if _, err := f.db.Exec("UPDATE hb_feishu_notices SET expires=0"); err != nil {
					t.Fatal(err)
				}
			}
			if _, err := f.AcceptCard(t.Context(), e); err != nil {
				t.Fatal(err)
			}
			if scenario == "queued_workspace" {
				f.config.Routes[0].Binding = &p.WorkspaceBinding{Workspace: in.Request.Workspace, Path: in.Request.WorkspacePath + "/changed"}
			}
			if scenario == "queued_target" {
				f.config.Routes[0].Target.Provider = "other-provider"
			}
			if err := f.ModelsOnce(t.Context()); err != nil {
				t.Fatal(err)
			}
			if mutations != 0 {
				t.Fatal("stale/foreign model card changed settings")
			}
		})
	}
}
func TestModelPaginationAndFreshPlannerUseSameDirectoryResolution(t *testing.T) {
	mutations := 0
	var selected p.ModelSelection
	c, f, cl, in := modelTestFrontend(t, func(op p.AgentOperation) (p.AgentResponse, error) {
		if op.Action == "models" {
			return modelResponse(testModelCatalog()), nil
		}
		if op.Action == "workspaces" {
			return modelResponse(map[string]string{"workspace": op.Workspace, "path": op.WorkspacePath}), nil
		}
		if op.Action == "model" {
			mutations++
			_ = json.Unmarshal(op.Arguments, &selected)
			return modelResponse(map[string]any{"next_model": selected}), nil
		}
		return p.AgentResponse{}, p.ErrUnsupported
	})
	if err := f.Accept(t.Context(), event(t, "all", "/models")); err != nil {
		t.Fatal(err)
	}
	if err := f.ModelsOnce(t.Context()); err != nil {
		t.Fatal(err)
	}
	clickModelOption(t, f, c, in, "/models page 1 ", "next-page")
	var card string
	_ = f.db.QueryRow("SELECT card FROM hb_feishu_notices ORDER BY rowid DESC LIMIT 1").Scan(&card)
	if !strings.Contains(card, "model-g") || strings.Contains(card, "gpt-8.1-sun") || mutations != 0 {
		t.Fatal("directory paging mutated or repeated first page")
	}
	f.planner = testPlanner(func(context.Context, port.DialogueInput) (port.DialoguePlan, error) {
		return port.DialoguePlan{Calls: []port.DialogueCall{{Name: "model", Argument: "8.2 sun high"}}}, nil
	})
	if err := f.Accept(t.Context(), managementEvent(t, "natural-model", "切换到 8.2 sun high")); err != nil {
		t.Fatal(err)
	}
	if err := f.DialogueOnce(t.Context()); err != nil {
		t.Fatal(err)
	}
	if mutations != 1 || selected.Model != "gpt-8.2-sun" || selected.Effort != "high" || cl.submissions != 0 {
		t.Fatal("management planner bypassed directory resolver", mutations, selected)
	}
}
func TestFrozenModelIntentSurvivesRestartAndChangingAliases(t *testing.T) {
	reads := 0
	var original p.AgentOperation
	c, f, _, in := modelTestFrontend(t, func(op p.AgentOperation) (p.AgentResponse, error) {
		if op.Action == "models" {
			reads++
			return modelResponse(testModelCatalog()), nil
		}
		original = op
		return p.AgentResponse{}, p.ErrUnavailable
	})
	in.Text = "/model 8.2 sun high"
	in.Command = "/model"
	if err := f.modelControl(t.Context(), "stable-model-operation", in, strings.Fields(in.Text)[1:]); err != nil {
		t.Fatal(err)
	}
	f.Close()
	cl := &managedClient{manage: func(op p.AgentOperation) (p.AgentResponse, error) {
		if op.Action == "models" {
			t.Fatal("old intent resolved against a replacement catalog")
		}
		if p.Fingerprint(op) != p.Fingerprint(original) {
			t.Fatal("same operation changed after restart")
		}
		return modelResponse(map[string]any{"next_model": p.ModelSelection{Model: "gpt-8.2-sun", Effort: "high"}}), nil
	}}
	fresh, err := Open(t.Context(), c, cl, func(context.Context, string, string, bool, string) error { return nil })
	if err != nil {
		t.Fatal(err)
	}
	defer fresh.Close()
	if err = fresh.modelControl(t.Context(), "stable-model-operation", in, strings.Fields(in.Text)[1:]); err != nil {
		t.Fatal(err)
	}
	if reads != 1 {
		t.Fatal("intent was not frozen")
	}
}

func TestMalformedModelAcknowledgementDoesNotClaimSuccessOrBlockNextInspection(t *testing.T) {
	mutations, queries := 0, 0
	_, f, _, _ := modelTestFrontend(t, func(op p.AgentOperation) (p.AgentResponse, error) {
		if op.Action == "models" {
			return modelResponse(testModelCatalog()), nil
		}
		var args p.ModelSelection
		_ = json.Unmarshal(op.Arguments, &args)
		if args.Model != "" {
			mutations++
			return modelResponse(map[string]any{"message": "not a settings receipt"}), nil
		}
		queries++
		return modelResponse(map[string]any{"next_model": p.ModelSelection{Model: "gpt-8.2-sun", Effort: "high"}}), nil
	})
	if err := f.Accept(t.Context(), event(t, "bad-ack", "/model 8.2 sun high")); err != nil {
		t.Fatal(err)
	}
	if err := f.ModelsOnce(t.Context()); err != nil {
		t.Fatal(err)
	}
	var text string
	_ = f.db.QueryRow("SELECT text FROM hb_feishu_receipts WHERE message='bad-ack' ORDER BY rowid DESC LIMIT 1").Scan(&text)
	if !strings.Contains(text, "待核对") || strings.Contains(text, "下一轮生效") {
		t.Fatal("malformed acknowledgement fabricated success")
	}
	if err := f.Accept(t.Context(), event(t, "inspect-next", "/model")); err != nil {
		t.Fatal(err)
	}
	if err := f.ModelsOnce(t.Context()); err != nil {
		t.Fatal(err)
	}
	if mutations != 1 || queries != 1 {
		t.Fatal("new inspection blocked or repeated mutation")
	}
}

func TestModelSwitchReportsClosestConfirmedEffort(t *testing.T) {
	catalog := modelcatalog.Catalog{Version: modelcatalog.Version, Selectable: true, Models: []modelcatalog.Entry{
		{Model: "flash-test-medium", EffortFamily: "flash-test", DefaultEffort: "medium", Efforts: []modelcatalog.Effort{{Effort: "medium"}}},
		{Model: "flash-test-high", EffortFamily: "flash-test", DefaultEffort: "high", Efforts: []modelcatalog.Effort{{Effort: "high"}}},
	}}
	changes := 0
	_, f, cl, _ := modelTestFrontend(t, func(op p.AgentOperation) (p.AgentResponse, error) {
		if op.Action == "models" {
			return modelResponse(catalog), nil
		}
		changes++
		var selection p.ModelSelection
		if json.Unmarshal(op.Arguments, &selection) != nil || selection != (p.ModelSelection{Model: "flash-test-medium", Effort: "xhigh"}) {
			t.Fatalf("original request lost: %s", op.Arguments)
		}
		return modelResponse(map[string]any{"next_model": p.ModelSelection{Model: "flash-test-high", Effort: "high"}, "adjusted_from": selection}), nil
	})
	if err := f.Accept(t.Context(), event(t, "closest-effort", "/model flash-test-medium xhigh")); err != nil {
		t.Fatal(err)
	}
	if err := f.ModelsOnce(t.Context()); err != nil {
		t.Fatal(err)
	}
	var text string
	if err := f.db.QueryRow("SELECT text FROM hb_feishu_receipts WHERE message='closest-effort' ORDER BY rowid DESC LIMIT 1").Scan(&text); err != nil {
		t.Fatal(err)
	}
	if changes != 1 || cl.submissions != 0 || !strings.Contains(text, "最接近的可用档位") || !strings.Contains(text, "flash-test-high · 思考强度：high") || !strings.Contains(text, "下一轮生效") {
		t.Fatalf("unexpected model switch receipt: %q", text)
	}
}

func TestReadOnlyModelDirectoryDoesNotOfferOrSubmitSelections(t *testing.T) {
	mutations := 0
	directory := testModelCatalog()
	directory.Selectable = false
	_, f, _, _ := modelTestFrontend(t, func(op p.AgentOperation) (p.AgentResponse, error) {
		if op.Action == "models" {
			return modelResponse(directory), nil
		}
		mutations++
		return p.AgentResponse{}, p.ErrUnsupported
	})
	if err := f.Accept(t.Context(), event(t, "read-only", "/model 8.2 sun high")); err != nil {
		t.Fatal(err)
	}
	if err := f.ModelsOnce(t.Context()); err != nil {
		t.Fatal(err)
	}
	if mutations != 0 {
		t.Fatal("read-only directory became a model control")
	}
}

func TestModelMenuCachesCatalogGroupsFamiliesAndShortensSharedPrefixes(t *testing.T) {
	catalog := modelcatalog.Catalog{Version: modelcatalog.Version, Source: "native_catalog", Selectable: true, Models: []modelcatalog.Entry{
		{Model: "gemini-4-hydrogen-high", Name: "Gemini 4 Hydrogen (High)", EffortFamily: "gemini-4-hydrogen", DefaultEffort: "high", Efforts: []modelcatalog.Effort{{Effort: "high"}}},
		{Model: "gemini-4-hydrogen-low", Name: "Gemini 4 Hydrogen (Low)", EffortFamily: "gemini-4-hydrogen", DefaultEffort: "low", Efforts: []modelcatalog.Effort{{Effort: "low"}}},
		{Model: "gemini-3.8-flash-high", Name: "Gemini 3.8 Flash (High)", EffortFamily: "gemini-3.8-flash", DefaultEffort: "high", Efforts: []modelcatalog.Effort{{Effort: "high"}}},
		{Model: "gemini-3.8-flash-medium", Name: "Gemini 3.8 Flash (Medium)", EffortFamily: "gemini-3.8-flash", DefaultEffort: "medium", Efforts: []modelcatalog.Effort{{Effort: "medium"}}},
		{Model: "claude-sonnet-4-6", Name: "Claude Sonnet 4.6 (Thinking)"},
		{Model: "claude-opus-4-6-thinking", Name: "Claude Opus 4.6 (Thinking)"},
	}}
	reads := 0
	mutations := 0
	var selected p.ModelSelection
	c, f, _, in := modelTestFrontend(t, func(op p.AgentOperation) (p.AgentResponse, error) {
		if op.Action == "models" {
			reads++
			return modelResponse(catalog), nil
		}
		if op.Action == "model" {
			mutations++
			_ = json.Unmarshal(op.Arguments, &selected)
			return modelResponse(map[string]any{"next_model": selected}), nil
		}
		return p.AgentResponse{}, p.ErrUnsupported
	})
	if err := f.Accept(t.Context(), event(t, "menu-1", "/models")); err != nil {
		t.Fatal(err)
	}
	if err := f.ModelsOnce(t.Context()); err != nil {
		t.Fatal(err)
	}
	if reads != 1 {
		t.Fatalf("expected 1 catalog read, got %d", reads)
	}
	for range 3 {
		if err := f.ReceiptOnce(t.Context()); err != nil {
			t.Fatal(err)
		}
	}
	var data string
	if err := f.db.QueryRow("SELECT data FROM hb_feishu_notices ORDER BY rowid DESC LIMIT 1").Scan(&data); err != nil {
		t.Fatal(err)
	}
	var options []noticeOption
	_ = json.Unmarshal([]byte(data), &options)
	seenLabels := map[string]bool{}
	var familyCommand string
	var directSingleFound bool
	for _, option := range options {
		if strings.HasPrefix(option.Action.Command, "/models family ") || strings.HasPrefix(option.Action.Command, "/model @") {
			if len([]rune(option.Action.Label)) > 14 {
				t.Fatalf("button label too long (%d runes): %q", len([]rune(option.Action.Label)), option.Action.Label)
			}
			if seenLabels[option.Action.Label] {
				t.Fatalf("duplicate button label: %q", option.Action.Label)
			}
			seenLabels[option.Action.Label] = true
			if strings.HasPrefix(option.Action.Command, "/models family ") {
				familyCommand = option.Action.Command
			}
			if strings.HasPrefix(option.Action.Command, "/model @") {
				directSingleFound = true
			}
		}
	}
	if familyCommand == "" || !directSingleFound {
		t.Fatalf("expected family grouping and direct single-option button, options=%+v", options)
	}
	// Clicking family option must use cached catalog (no new models RPC).
	clickModelOption(t, f, c, in, "/models family ", "family-click")
	if reads != 1 {
		t.Fatalf("expected cached catalog on family click, got reads=%d", reads)
	}
	clickModelOption(t, f, c, in, "/model @", "effort-click")
	if mutations != 1 || !strings.HasPrefix(selected.Model, "gemini-4-hydrogen-") {
		t.Fatalf("unexpected selection after family choice: mutations=%d selected=%+v", mutations, selected)
	}
	// Explicit refresh bypasses cache.
	if err := f.Accept(t.Context(), event(t, "refresh", "/models refresh")); err != nil {
		t.Fatal(err)
	}
	if err := f.ModelsOnce(t.Context()); err != nil {
		t.Fatal(err)
	}
	if reads != 2 {
		t.Fatalf("expected refresh to re-read catalog, got reads=%d", reads)
	}
}

func TestModelPageFiltersUnselectableEffortsAndShortensPrefixLabels(t *testing.T) {
	catalog := modelcatalog.Catalog{Version: modelcatalog.Version, Source: "native_catalog", Selectable: true, Models: []modelcatalog.Entry{
		{Model: "gpt-6.2-sol", Efforts: []modelcatalog.Effort{{Effort: "low"}, {Effort: "high"}}},
		{Model: "gpt-6.2-astra", Efforts: []modelcatalog.Effort{{Effort: "low"}}},
		{Model: "gpt-6.1-terra", Efforts: []modelcatalog.Effort{{Effort: "low"}, {Effort: "high"}}},
	}}
	_, f, _, _ := modelTestFrontend(t, func(op p.AgentOperation) (p.AgentResponse, error) {
		if op.Action == "models" {
			return modelResponse(catalog), nil
		}
		return p.AgentResponse{}, p.ErrUnsupported
	})
	if err := f.Accept(t.Context(), event(t, "filter-effort", "/model gpt-6 high")); err != nil {
		t.Fatal(err)
	}
	if err := f.ModelsOnce(t.Context()); err != nil {
		t.Fatal(err)
	}
	var card string
	if err := f.db.QueryRow("SELECT card FROM hb_feishu_notices ORDER BY rowid DESC LIMIT 1").Scan(&card); err != nil {
		t.Fatal(err)
	}
	if strings.Contains(card, "gpt-6.2-astra") || strings.Contains(card, "不支持所选强度") {
		t.Fatalf("unselectable model leaked into choices: %s", card)
	}
	if !strings.Contains(card, "1·6.2-sol") || !strings.Contains(card, "2·6.1-terra") {
		t.Fatalf("expected shortened distinct labels without shared gpt- prefix: %s", card)
	}
}
