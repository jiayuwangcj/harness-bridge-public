package port

import (
	"context"
	p "github.com/jiayuwangcj/harness-bridge-public/pkg/protocol"
	"time"
)

// EnrollmentChallenge is private service state. Only URL and expiry are
// returned to the authorized owner; Code never enters a model tool result.
type EnrollmentChallenge struct {
	Code     string    `json:"code"`
	URL      string    `json:"url"`
	Expires  time.Time `json:"expires"`
	Interval int       `json:"interval"`
}
type BotCredentials struct {
	App    string `json:"app"`
	Secret string `json:"secret"`
}
type EnrollmentPoll struct {
	State       string // pending, slow_down, denied, expired, authorized
	Credentials BotCredentials
}

// BotProvisioner owns the platform's application registration contract.
// Poll resumes an existing ceremony; it must never create another application.
type BotProvisioner interface {
	Begin(context.Context) (EnrollmentChallenge, error)
	Poll(context.Context, EnrollmentChallenge) (EnrollmentPoll, error)
}

// BotAuthorizationProvisioner adds permissions to an already managed app.
// It must pin the app in the human confirmation link, never create a new bot.
type BotAuthorizationProvisioner interface {
	BeginAuthorization(context.Context, BotCredentials) (EnrollmentChallenge, error)
}

type BotPermissionReport struct {
	Required []string
	Missing  []string
}

// BotPermissionReader observes effective platform grants without changing them.
type BotPermissionReader interface {
	BotPermissions(context.Context, BotCredentials) (BotPermissionReport, error)
}
type ManagedBot struct {
	ProjectGroups bool                `json:"project_groups,omitempty"`
	Conversations []p.Origin          `json:"conversations,omitempty"`
	Workspaces    []string            `json:"workspaces,omitempty"`
	Binding       *p.WorkspaceBinding `json:"binding,omitempty"`
	Targets       []p.ExecutionChoice `json:"targets,omitempty"`
	ID            string              `json:"id"`
	Alias         string              `json:"alias"`
	Owner         p.Origin            `json:"owner"`
	Credentials   BotCredentials      `json:"credentials"`
	Identity      string              `json:"identity,omitempty"`
	Token         string              `json:"token"`
	TokenFile     string              `json:"token_file"`
	SecretFile    string              `json:"secret_file"`
	StateDir      string              `json:"state_dir"`
	PairCode      string              `json:"pair_code,omitempty"`
	PairExpires   time.Time           `json:"pair_expires,omitempty"`
	Origin        *p.Origin           `json:"origin,omitempty"`
	Target        p.Target            `json:"target"`
	Workspace     string              `json:"workspace"`
	Session       string              `json:"session"`
}

// ManagedBotConnector verifies the new bot and proves its initial route using
// a one-use pairing challenge before normal task ingress can be enabled.
type ManagedBotConnector interface {
	Identity(context.Context, BotCredentials) (string, error)
	Enroll(context.Context, ManagedBot, func(p.Origin) error) error
	Run(context.Context, ManagedBot) error
	Connection(ManagedBot) string
	URL(ManagedBot) string
}

// ConversationRegistrar admits an exact verified origin with a durable grant.
type ConversationRegistrar func(context.Context, p.Origin) error

// Optional composition preserves existing private-only connectors.
type ManagedConversationConnector interface {
	RunWithConversations(context.Context, ManagedBot, ConversationRegistrar) error
}
