package protocol

import (
	"strings"
	"unicode/utf8"
)

const GroupVersion = "hb.conversation-group.v1"

// Identity and parent evidence are supplied by the host, never tool arguments.
type GroupOperation struct {
	Version   string `json:"version"`
	ID        string `json:"id"`
	Parent    string `json:"parent"`
	Attempt   string `json:"attempt"`
	Origin    Origin `json:"origin"`
	Action    string `json:"action"`
	Field     string `json:"field,omitempty"`
	Value     string `json:"value,omitempty"`
	Operation string `json:"operation,omitempty"`
}

func (o GroupOperation) Validate() error {
	if o.Version != GroupVersion || !ValidDelegationID(o.ID) || o.Parent == "" || o.Attempt == "" || o.Origin.Validate() != nil {
		return ErrInvalid
	}
	switch o.Action {
	case "status":
		if !ValidDelegationID(o.Operation) || o.Field != "" || o.Value != "" {
			return ErrInvalid
		}
	case "get":
		if o.Origin.Kind != "group" || !ValidGroupField(o.Field) || o.Value != "" || o.Operation != "" {
			return ErrInvalid
		}
	case "set":
		if o.Origin.Kind != "group" || !ValidGroupValue(o.Field, o.Value) || o.Operation != "" {
			return ErrInvalid
		}
	case "create":
		if !ValidGroupValue("name", o.Value) || o.Field != "" || o.Operation != "" {
			return ErrInvalid
		}
	default:
		return ErrInvalid
	}
	return nil
}

func ValidGroupField(field string) bool {
	return field == "name" || field == "description" || field == "announcement"
}
func ValidGroupValue(field, value string) bool {
	limit := map[string]int{"name": 100, "description": 500, "announcement": 4000}[field]
	return limit > 0 && strings.TrimSpace(value) != "" && !strings.ContainsRune(value, '\x00') && utf8.RuneCountInString(value) <= limit
}

type GroupStatus struct {
	Version           string             `json:"version"`
	Operation         string             `json:"operation"`
	State             string             `json:"state"`
	Field             *ConversationField `json:"field,omitempty"`
	Chat              string             `json:"chat,omitempty"`
	ProjectRegistered bool               `json:"project_registered,omitempty"`
	ErrorCode         string             `json:"error_code,omitempty"`
}
