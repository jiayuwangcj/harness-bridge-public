package protocol

import (
	"encoding/json"
	"unicode/utf8"
)

const MaxPreviewBytes = 18000

type TextPreview struct {
	Text string `json:"text"`
}

func ValidPreview(text string) bool {
	if text == "" || !utf8.ValidString(text) {
		return false
	}
	raw, _ := json.Marshal(text)
	return len(raw) <= MaxPreviewBytes
}
