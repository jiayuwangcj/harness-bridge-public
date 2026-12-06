package feishu

import (
	"errors"
	"strings"

	"github.com/jiayuwangcj/harness-bridge-public/pkg/port"
	p "github.com/jiayuwangcj/harness-bridge-public/pkg/protocol"
)

var errDialogueDeferred = errors.New("dialogue_apply_deferred")

type controlTarget struct {
	Known   bool   `json:"known"`
	ID      string `json:"id,omitempty"`
	Attempt string `json:"attempt,omitempty"`
}

func taskForControl(tasks []p.Task, kind string) *p.Task {
	for i := range tasks {
		t := &tasks[i]
		paused := t.Result != nil && t.Result.Phase == "paused" && !t.State.Terminal()
		active := t.State == p.Accepted || t.State == p.Running || t.State == p.Dispatching
		if kind == "resume" && paused || kind == "steer" && active && !paused || kind == "stop" && active || kind == "cancel" && paused {
			return t
		}
	}
	if kind == "stop" || kind == "cancel" {
		for i := len(tasks) - 1; i >= 0; i-- {
			if tasks[i].State == p.Queued {
				return &tasks[i]
			}
		}
	}
	return nil
}

// Planning belongs to each message. Only binding mutations/project handoff
// serialize per origin; scoped inspections and task controls stay independent.
func independentDialogue(plan port.DialoguePlan) bool {
	if plan.Dispatch || plan.ReplacePending {
		return false
	}
	for _, call := range plan.Calls {
		if dialogueInspection(call) {
			continue
		}
		switch call.Name {
		case "handoff", "stop", "cancel", "resume", "steer", "append":
		case "recover":
			args := strings.Fields(call.Argument)
			if len(args) > 0 && args[0] == "new" {
				return false
			}
		default:
			return false
		}
	}
	return true
}

func (f *Frontend) dialogueScopeCurrent(in Inbound) bool {
	route := f.route(in.Request.Origin)
	if route == nil {
		return false
	}
	current := in
	applyWorkspaceRoute(&current, *route)
	return sessionScope(current.Request) == sessionScope(in.Request)
}
