package feishu

import (
	"strings"

	p "github.com/jiayuwangcj/harness-bridge-public/pkg/protocol"
)

// User-facing aliases describe the harness, not a node-specific target ID.
// The bound workspace already proves which physical worktree is in scope.
func agentAlias(choice p.ExecutionChoice) string {
	capability := strings.ToLower(strings.TrimSpace(choice.Target.Capability))
	kind := strings.TrimSuffix(strings.TrimPrefix(capability, "agent."), ".turn.v1")
	switch kind {
	case "claude-code":
		return "cc"
	case "codex":
		return "cx"
	case "cursor", "cursor-agent":
		return "cu"
	case "antigravity", "google-antigravity":
		return "agy"
	}
	provider := strings.ToLower(choice.Target.Provider)
	switch {
	case strings.Contains(provider, "claude-code"):
		return "cc"
	case strings.Contains(provider, "codex"):
		return "cx"
	case strings.Contains(provider, "cursor"):
		return "cu"
	case strings.Contains(provider, "antigravity"):
		return "agy"
	}
	return ""
}

func agentLabel(choice p.ExecutionChoice) string {
	label := agentAlias(choice)
	if label == "" {
		label = choice.ID
	} else if choice.ID == "default" {
		label = "default/" + label
	}
	if choice.Target.Node != "" {
		label += " · " + choice.Target.Node
	}
	return label
}

func agentButtonLabel(choice p.ExecutionChoice) string {
	if alias := agentAlias(choice); alias != "" {
		return alias
	}
	return choice.ID
}

// resolveAgentChoice accepts a legacy target ID or a harness alias. Aliases are
// resolved inside the already workspace-filtered candidate list; the current
// target wins when several workers of the same harness share that worktree.
func resolveAgentChoice(arg string, choices []p.ExecutionChoice, current p.Target) (*p.ExecutionChoice, error) {
	if arg == "" {
		return nil, p.ErrInvalid
	}
	for i := range choices {
		if choices[i].ID == arg {
			return &choices[i], nil
		}
	}
	alias := strings.ToLower(strings.TrimSpace(arg))
	switch alias {
	case "cc", "cx", "cu", "agy":
	default:
		return nil, p.ErrNotFound
	}
	var matches []int
	for i := range choices {
		if agentAlias(choices[i]) == alias {
			matches = append(matches, i)
		}
	}
	if len(matches) == 0 {
		return nil, p.ErrNotFound
	}
	for _, i := range matches {
		if choices[i].Target == current {
			return &choices[i], nil
		}
	}
	var sameNode []int
	for _, i := range matches {
		if choices[i].Target.Node == current.Node {
			sameNode = append(sameNode, i)
		}
	}
	if len(sameNode) == 1 {
		return &choices[sameNode[0]], nil
	}
	if len(matches) == 1 {
		return &choices[matches[0]], nil
	}
	return nil, p.ErrConflict
}
