package protocol

import "time"

const BotManagementVersion = "hb.bot-management.v1"

// BotOperation is submitted by a host-bound tool. Origin, parent and attempt
// come from the invocation, never from model arguments.
type BotOperation struct {
	Version string `json:"version"`
	Action  string `json:"action"`
	Alias   string `json:"alias,omitempty"`
	Parent  string `json:"parent"`
	Attempt string `json:"attempt"`
	Origin  Origin `json:"origin"`
}

type BotView struct {
	Permissions     *BotPermissionView `json:"permissions,omitempty"`
	Alias           string             `json:"alias"`
	State           string             `json:"state"`
	VerificationURL string             `json:"verification_url,omitempty"`
	Expires         time.Time          `json:"expires,omitempty"`
	PairingCommand  string             `json:"pairing_command,omitempty"`
	PairingExpires  time.Time          `json:"pairing_expires,omitempty"`
	BotURL          string             `json:"bot_url,omitempty"`
	Connection      string             `json:"connection,omitempty"`
	Note            string             `json:"note,omitempty"`
}

type BotPermissionView struct {
	Operation       string    `json:"operation"`
	State           string    `json:"state"`
	Required        []string  `json:"required,omitempty"`
	Missing         []string  `json:"missing,omitempty"`
	VerificationURL string    `json:"verification_url,omitempty"`
	Expires         time.Time `json:"expires,omitempty"`
	CheckedAt       time.Time `json:"checked_at,omitempty"`
}
