package protocol

import (
	"regexp"
	"strings"
	"time"
)

const DelegationVersion = "hb.delegate.v1"
const MaxDelegationText = 32 << 10

var delegationID = regexp.MustCompile(`^[a-f0-9]{64}$`)
var peerID = regexp.MustCompile(`^[A-Za-z][A-Za-z0-9_-]{0,63}$`)

// Subject is separate from Origin: an external bot is never a human requester.
// Namespace is the identity issuer/application's namespace, not a display name.
type Subject struct {
	Kind      string `json:"kind"`
	Namespace string `json:"namespace"`
	ID        string `json:"id"`
}

func UserSubject(o Origin) Subject     { return Subject{"user", Key(o.Platform, o.App), o.Actor} }
func ValidDelegationID(id string) bool { return delegationID.MatchString(id) }
func ValidPeerID(id string) bool       { return peerID.MatchString(id) }

type DelegationRequest struct {
	Version   string  `json:"version"`
	ID        string  `json:"id"`
	Parent    string  `json:"parent"`
	Attempt   string  `json:"attempt"`
	Origin    Origin  `json:"origin"`
	Requester Subject `json:"requester"`
	Target    string  `json:"target"`
	Text      string  `json:"text"`
}

func (r DelegationRequest) Validate() error {
	if r.Version != DelegationVersion || !ValidDelegationID(r.ID) || !ValidPeerID(r.Target) || r.Origin.Validate() != nil || r.Requester != UserSubject(r.Origin) || required(r.Parent, r.Attempt) != nil || strings.TrimSpace(r.Text) == "" || len(r.Text) > MaxDelegationText {
		return ErrInvalid
	}
	return nil
}

type AgentPeer struct {
	ID          string   `json:"id"`
	Description string   `json:"description"`
	Subject     Subject  `json:"subject"`
	Origins     []Origin `json:"origins"`
}

// Only a candidate reply is observed. Platform delivery is not a receipt of
// remote execution, and stopping local waiting never proves remote cancellation.
type DelegationStatus struct {
	ID        string `json:"id"`
	State     string `json:"state"`
	Text      string `json:"text,omitempty"`
	ErrorCode string `json:"error_code,omitempty"`
}

// Recovery binds a new caller to the same complete source as the old handoff.
// It only observes or stops local waiting; it never sends the task again.
type DelegationRecovery struct {
	Version string `json:"version"`
	ID      string `json:"id"`
	Origin  Origin `json:"origin"`
	Parent  string `json:"parent"`
	Attempt string `json:"attempt"`
	Cancel  bool   `json:"cancel,omitempty"`
}
type DelegationReceipt struct {
	Message string `json:"message"`
	Thread  string `json:"thread"`
}
type Delegation struct {
	Request      DelegationRequest `json:"request"`
	Peer         Subject           `json:"peer"`
	Anchor       string            `json:"anchor"`
	Deadline     time.Time         `json:"deadline"`
	Receipt      DelegationReceipt `json:"receipt"`
	ReplyMessage string            `json:"reply_message,omitempty"`
	Status       DelegationStatus  `json:"status"`
}
type AgentReply struct {
	ID      string
	Origin  Origin // Actor identifies the bot; it is never used to submit a task.
	Sender  Subject
	Message string
	Text    string
}
