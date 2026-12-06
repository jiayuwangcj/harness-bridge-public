package botmanager

import (
	"context"
	"time"

	"github.com/jiayuwangcj/harness-bridge-public/pkg/port"
	p "github.com/jiayuwangcj/harness-bridge-public/pkg/protocol"
)

// Authorization is independent of enrollment and ingress. Updating an existing
// app never replaces its identity, credentials, route, native session or grants.
type authorizationRecord struct {
	ID        string                   `json:"id"`
	State     string                   `json:"state"`
	Challenge port.EnrollmentChallenge `json:"challenge"`
	NextPoll  time.Time                `json:"next_poll"`
	CheckedAt time.Time                `json:"checked_at"`
	Required  []string                 `json:"required,omitempty"`
	Missing   []string                 `json:"missing,omitempty"`
}

func (s *Service) beginAuthorization(ctx context.Context, op p.BotOperation) ([]p.BotView, error) {
	native, ok := s.provisioner.(port.BotAuthorizationProvisioner)
	if !ok {
		return nil, p.ErrUnsupported
	}
	if _, ok := s.connector.(port.BotPermissionReader); !ok {
		return nil, p.ErrUnsupported
	}
	id := p.Key(p.Fingerprint(op.Origin), op.Alias)
	s.mu.Lock()
	r := s.journal.Records[id]
	if r == nil {
		s.mu.Unlock()
		return nil, p.ErrNotFound
	}
	if r.State != "configured" && r.State != "authorized" && r.State != "pairing" && r.State != "pairing_expired" {
		s.mu.Unlock()
		return nil, p.ErrConflict
	}
	if a := r.Authorization; a != nil && (a.State == "creating" || a.State == "unknown" || a.State == "awaiting_authorization" || a.State == "checking" && a.Challenge.Code != "" || a.State == "granted" && time.Since(a.CheckedAt) < time.Minute) {
		v := s.view(r)
		s.mu.Unlock()
		return []p.BotView{v}, nil
	}
	a := &authorizationRecord{ID: p.ID(), State: "creating"}
	previous := r.Authorization
	r.Authorization = a
	if err := s.save(); err != nil {
		r.Authorization = previous
		s.mu.Unlock()
		return nil, err
	}
	credentials := r.Bot.Credentials
	s.mu.Unlock()
	challenge, err := native.BeginAuthorization(ctx, credentials)
	s.mu.Lock()
	defer s.mu.Unlock()
	if err != nil {
		a.State = "unknown"
	} else {
		a.Challenge, a.State, a.NextPoll = challenge, "awaiting_authorization", time.Now()
	}
	if err := s.save(); err != nil {
		return nil, err
	}
	return []p.BotView{s.view(r)}, nil
}

func (s *Service) stepAuthorization(ctx context.Context, id string, snapshot record) {
	reader, ok := s.connector.(port.BotPermissionReader)
	if !ok || snapshot.Authorization == nil {
		return
	}
	a := *snapshot.Authorization
	if a.State == "creating" {
		return
	}
	if a.State == "awaiting_authorization" {
		if time.Now().After(a.Challenge.Expires) {
			a.State = "expired"
		} else {
			poll, err := s.provisioner.Poll(ctx, a.Challenge)
			if err == nil {
				switch poll.State {
				case "authorized":
					if poll.Credentials.App != snapshot.Bot.Credentials.App {
						a.State = "app_mismatch"
					} else {
						a.State = "checking"
					}
				case "expired", "denied", "unsupported":
					a.State = poll.State
				case "slow_down":
					a.Challenge.Interval = min(60, a.Challenge.Interval+5)
				}
			}
		}
	}
	// Read effective grants even after a lost poll response. The target is the
	// original app, never any credentials returned by the update ceremony.
	report, err := reader.BotPermissions(ctx, snapshot.Bot.Credentials)
	if err == nil && validPermissionReport(report) {
		a.Required = append([]string(nil), report.Required...)
		a.Missing = append([]string(nil), report.Missing...)
		a.CheckedAt = time.Now()
		if len(report.Missing) == 0 {
			a.State = "granted"
		} else if a.State == "checking" || a.State == "granted" || a.State == "check_failed" {
			a.State = "missing"
		}
	} else {
		// An old successful observation is not proof of current authorization.
		a.CheckedAt = time.Time{}
		if a.State == "checking" || a.State == "granted" || a.State == "missing" {
			a.State = "check_failed"
		}
	}
	delay := 60 * time.Second
	if a.State == "awaiting_authorization" {
		delay = time.Duration(max(1, a.Challenge.Interval)) * time.Second
	}
	a.NextPoll = time.Now().Add(delay)
	s.mu.Lock()
	defer s.mu.Unlock()
	r := s.journal.Records[id]
	if r == nil || r.Authorization == nil || r.Authorization.ID != a.ID || r.Authorization.State != snapshot.Authorization.State || r.State == "cancelled" {
		return
	}
	previous := r.Authorization
	r.Authorization = &a
	if s.save() != nil {
		r.Authorization = previous
	}
}

func validPermissionReport(report port.BotPermissionReport) bool {
	if len(report.Required) == 0 || len(report.Required) > 128 || len(report.Missing) > len(report.Required) {
		return false
	}
	required := map[string]bool{}
	for _, scope := range report.Required {
		if scope == "" || len(scope) > 256 || required[scope] {
			return false
		}
		required[scope] = true
	}
	for _, scope := range report.Missing {
		if !required[scope] {
			return false
		}
		required[scope] = false
	}
	return true
}
