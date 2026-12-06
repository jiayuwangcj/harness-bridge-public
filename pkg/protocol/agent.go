package protocol

import "encoding/json"

const AgentVersion = "hb.agent.v1"

type ModelSelection struct {
	Model  string `json:"model"`
	Effort string `json:"effort,omitempty"`
}
type AgentOperation struct {
	WorkspacePath string          `json:"workspace_path,omitempty"`
	Version       string          `json:"version"`
	ID            string          `json:"id"`
	Origin        Origin          `json:"origin"`
	Target        Target          `json:"target"`
	Workspace     string          `json:"workspace"`
	Session       string          `json:"session"`
	Action        string          `json:"action"`
	Arguments     json.RawMessage `json:"arguments,omitempty"`
}
type AgentResponse struct {
	Version string          `json:"version"`
	Data    json.RawMessage `json:"data"`
}

// SessionCandidate is a scoped offer, not authority conveyed by a native ID.
// Choice is opaque, short lived, and usable only by its original caller.
type SessionCandidate struct {
	Key       string `json:"key,omitempty"`
	Choice    string `json:"choice"`
	Title     string `json:"title"`
	Preview   string `json:"preview,omitempty"`
	UpdatedAt int64  `json:"updated_at"`
	Source    string `json:"source"`
	Owned     bool   `json:"owned"`
	Disabled  bool   `json:"disabled,omitempty"`
}
type SessionCandidates struct {
	Items    []SessionCandidate `json:"items"`
	Cursor   string             `json:"cursor,omitempty"`
	Current  bool               `json:"current"`
	External bool               `json:"external"`
}

// ExecutionChoice is an operator-configured target, never a host path from chat.
type WorkspaceBinding struct {
	Workspace string `json:"workspace"`
	Path      string `json:"path"`
}

func WorkspaceSession(base, workspace string) string { return Key(base, "workspace", workspace) }

// ConversationSession isolates a group's sessions from its paired private chat.
func ConversationSession(base string, origin Origin) string {
	origin.Thread = ""
	return Key(base, "conversation", Fingerprint(origin))
}
func ValidWorkspaces(primary string, choices []string) bool {
	seen := map[string]bool{}
	for _, id := range choices {
		if !ValidPeerID(id) || id == primary || seen[id] {
			return false
		}
		seen[id] = true
	}
	return true
}

type ExecutionChoice struct {
	Workspaces []string          `json:"workspaces,omitempty"`
	Binding    *WorkspaceBinding `json:"binding,omitempty"`
	ID         string            `json:"id"`
	Target     Target            `json:"target"`
}

func ChoiceSession(base string, target Target) string { return Key(base, Fingerprint(target)) }
func ValidChoices(choices []ExecutionChoice, primary Target) bool {
	seen := map[string]bool{"default": true}
	for _, v := range choices {
		if !ValidWorkspaces("", v.Workspaces) || !ValidPeerID(v.ID) || seen[v.ID] || v.Target == primary || v.Target.Node == "" || v.Target.Provider == "" || v.Target.Capability == "" {
			return false
		}
		seen[v.ID] = true
	}
	return true
}
