package feishu

import (
	"context"
	"encoding/json"
	"sort"
	"time"

	"github.com/jiayuwangcj/harness-bridge-public/pkg/port"
	p "github.com/jiayuwangcj/harness-bridge-public/pkg/protocol"
)

type dialogueTasks struct {
	Available bool                     `json:"available"`
	Active    []map[string]any         `json:"active"`
	Recent    []map[string]any         `json:"recent"`
	Controls  map[string]controlTarget `json:"controls"`
}

// Management routing sees scoped execution facts, not just its own prior tools.
// Native thread IDs and other conversations never enter the routing context.
func (f *Frontend) dialogueTaskContext(ctx context.Context, id string, in Inbound) dialogueTasks {
	v := dialogueTasks{Active: []map[string]any{}, Recent: []map[string]any{}}
	if in.Request.WorkspacePath == "" {
		return v
	}
	query, cancel := context.WithTimeout(ctx, 4*time.Second)
	defer cancel()
	raw, err := f.agentOperation(query, p.Key(id, "routing-tasks"), in, "ps", map[string]any{})
	var tasks []p.Task
	if err != nil || json.Unmarshal(raw, &tasks) != nil {
		return v
	}
	v.Available = true
	sort.SliceStable(tasks, func(i, j int) bool { return tasks[i].Order > tasks[j].Order })
	var scoped []p.Task
	for _, task := range tasks {
		if sessionScope(task.Request) != sessionScope(in.Request) {
			continue
		}
		scoped = append(scoped, task)
		item := map[string]any{"id": task.ID, "state": task.State}
		if task.Result != nil && task.Result.Phase != "" {
			item["phase"] = task.Result.Phase
		}
		if runningSupplement(task) {
			v.Active = append(v.Active, item)
		}
		if len(v.Recent) < 3 {
			var input, output struct {
				Text string `json:"text"`
			}
			if json.Unmarshal(task.Request.Input, &input) == nil {
				item["user_text"] = clippedDialogueText(input.Text)
			}
			if task.Result != nil && json.Unmarshal(task.Result.Output, &output) == nil {
				item["result_text"] = clippedDialogueText(output.Text)
			}
			v.Recent = append(v.Recent, item)
		}
	}
	v.Controls = map[string]controlTarget{}
	for _, kind := range []string{"stop", "cancel", "resume", "steer"} {
		target := controlTarget{Known: true}
		if task := taskForControl(scoped, kind); task != nil {
			target.ID, target.Attempt = task.ID, task.Attempt
		}
		v.Controls[kind] = target
	}
	return v
}

func (f *Frontend) dialoguePlanningInput(ctx context.Context, id string, in Inbound) port.DialogueInput {
	if route := f.route(in.Request.Origin); route != nil {
		applyWorkspaceRoute(&in, *route)
	}
	tasks := f.dialogueTaskContext(ctx, id, in)
	var current map[string]any
	_ = json.Unmarshal(f.dialogueContext(ctx, id, in), &current)
	current["execution_context"] = tasks
	raw, _ := json.Marshal(current)
	var supplements []planningSupplement
	encoded, _ := json.Marshal(current["pending_supplements"])
	_ = json.Unmarshal(encoded, &supplements)
	var appendArguments []string
	for _, supplement := range supplements {
		appendArguments = append(appendArguments, supplement.Actions...)
	}
	var tools []port.ToolDefinition
	for _, tool := range dialogueTools {
		if tool.Name == "cluster" && !f.config.ClusterStatus {
			continue
		}
		// A steer is a control of an existing activity, never a new task.
		if tool.Name == "steer" && len(tasks.Active) == 0 {
			continue
		}
		tool.Parameters = json.RawMessage(`{"type":"object","properties":{"argument":{"type":"string"}},"required":["argument"],"additionalProperties":false}`)
		if tool.Name == "append" {
			if len(appendArguments) == 0 {
				continue
			}
			tool.Parameters, _ = json.Marshal(map[string]any{"type": "object", "properties": map[string]any{"argument": map[string]any{"type": "string", "enum": appendArguments}}, "required": []string{"argument"}, "additionalProperties": false})
		}
		tools = append(tools, tool)
	}
	return port.DialogueInput{Text: in.Text, Context: raw, Tools: tools}
}

func validPlanningTools(plan port.DialoguePlan, tools []port.ToolDefinition) bool {
	allowed := map[string]port.ToolDefinition{}
	for _, tool := range tools {
		allowed[tool.Name] = tool
	}
	for _, call := range plan.Calls {
		tool, ok := allowed[call.Name]
		if !ok {
			return false
		}
		var schema struct {
			Properties struct {
				Argument struct {
					Enum []string `json:"enum"`
				} `json:"argument"`
			} `json:"properties"`
		}
		if len(tool.Parameters) > 0 && json.Unmarshal(tool.Parameters, &schema) != nil {
			return false
		}
		if values := schema.Properties.Argument.Enum; values != nil {
			matched := false
			for _, value := range values {
				matched = matched || value == call.Argument
			}
			if !matched {
				return false
			}
		}
	}
	return true
}
