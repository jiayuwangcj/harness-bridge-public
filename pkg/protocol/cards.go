package protocol

import (
	"net/url"
	"strings"
)

const CardVersion = "hb.conversation-card.v1"

type CardButton struct {
	Text string `json:"text"`
	URL  string `json:"url"`
}
type CardContent struct {
	Title   string       `json:"title,omitempty"`
	Text    string       `json:"text"`
	Buttons []CardButton `json:"buttons,omitempty"`
}

func (c CardContent) Validate() error {
	if strings.TrimSpace(c.Text) == "" || len(c.Text) > 12000 || len(c.Title) > 300 || len(c.Buttons) > 3 {
		return ErrInvalid
	}
	for _, b := range c.Buttons {
		u, e := url.Parse(b.URL)
		if e != nil || u.Scheme != "https" || u.Hostname() == "" || u.User != nil || len(b.URL) > 4096 || strings.ContainsAny(b.URL, "\r\n") || strings.TrimSpace(b.Text) == "" || len(b.Text) > 120 {
			return ErrInvalid
		}
	}
	return nil
}

// Scope and operation identity are supplied by the host, never the model.
type CardOperation struct {
	Version string       `json:"version"`
	ID      string       `json:"id"`
	Parent  string       `json:"parent"`
	Attempt string       `json:"attempt"`
	Origin  Origin       `json:"origin"`
	Action  string       `json:"action"`
	Handle  string       `json:"handle,omitempty"`
	Card    *CardContent `json:"card,omitempty"`
}

func (o CardOperation) Validate() error {
	if o.Version != CardVersion || !ValidDelegationID(o.ID) || o.Parent == "" || o.Attempt == "" || o.Origin.Validate() != nil {
		return ErrInvalid
	}
	switch o.Action {
	case "send":
		if o.Handle != "" || o.Card == nil {
			return ErrInvalid
		}
	case "update":
		if !ValidDelegationID(o.Handle) || o.Card == nil {
			return ErrInvalid
		}
	case "status":
		if !ValidDelegationID(o.Handle) || o.Card != nil {
			return ErrInvalid
		}
		return nil
	default:
		return ErrInvalid
	}
	return o.Card.Validate()
}

type CardStatus struct {
	Version   string `json:"version"`
	Operation string `json:"operation"`
	Handle    string `json:"handle"`
	State     string `json:"state"` // sending, delivered, rejected or unknown
	ErrorCode string `json:"error_code,omitempty"`
}
