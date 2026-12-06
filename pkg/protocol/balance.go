package protocol

import (
	"regexp"
	"time"
)

// AccountBalance is money reported by a provider, independent of token usage
// and subscription rate windows. Amounts retain the provider's decimal strings.
type AccountBalance struct {
	Provider    string        `json:"provider"`
	Status      string        `json:"status"` // available or unavailable
	CheckedAt   time.Time     `json:"checked_at"`
	IsAvailable *bool         `json:"is_available,omitempty"`
	Balances    []BalanceInfo `json:"balance_infos,omitempty"`
}

type BalanceInfo struct {
	Currency string `json:"currency"`
	Total    string `json:"total_balance"`
	Granted  string `json:"granted_balance"`
	ToppedUp string `json:"topped_up_balance"`
}

var balanceAmount = regexp.MustCompile(`^-?[0-9]+(?:\.[0-9]+)?$`)

func (b AccountBalance) Validate() error {
	if !ValidPeerID(b.Provider) || b.CheckedAt.IsZero() || b.Status != "available" && b.Status != "unavailable" {
		return ErrInvalid
	}
	if b.Status == "unavailable" {
		if b.IsAvailable != nil || len(b.Balances) != 0 {
			return ErrInvalid
		}
		return nil
	}
	if b.IsAvailable == nil || len(b.Balances) == 0 || len(b.Balances) > 16 {
		return ErrInvalid
	}
	seen := map[string]bool{}
	for _, v := range b.Balances {
		if len(v.Currency) != 3 || seen[v.Currency] {
			return ErrInvalid
		}
		for _, c := range v.Currency {
			if c < 'A' || c > 'Z' {
				return ErrInvalid
			}
		}
		seen[v.Currency] = true
		for _, amount := range []string{v.Total, v.Granted, v.ToppedUp} {
			if len(amount) > 64 || !balanceAmount.MatchString(amount) {
				return ErrInvalid
			}
		}
	}
	return nil
}
