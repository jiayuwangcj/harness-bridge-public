package codex

import (
	"encoding/json"

	"github.com/jiayuwangcj/harness-bridge-public/internal/provider/textstream"
)

type commentaryPreview struct {
	stream       textstream.Stream
	thread, turn string
	items        map[string]bool
}

func (s *commentaryPreview) consume(m rpcMessage) (bool, error) {
	var v struct {
		Thread string     `json:"threadId"`
		Turn   string     `json:"turnId"`
		ID     string     `json:"itemId"`
		Delta  string     `json:"delta"`
		Item   nativeItem `json:"item"`
	}
	if json.Unmarshal(m.Params, &v) != nil || v.Thread != s.thread || v.Turn != s.turn {
		return false, nil
	}
	if s.items == nil {
		s.items = map[string]bool{}
	}
	switch m.Method {
	case "item/started":
		if v.Item.ID != "" && v.Item.Type == "agentMessage" && v.Item.Phase == "commentary" {
			s.items[v.Item.ID] = true
		}
	case "item/agentMessage/delta":
		if s.items[v.ID] {
			return false, s.stream.Append(v.ID, v.Delta, false)
		}
	case "item/completed":
		if s.items[v.Item.ID] && v.Item.Type == "agentMessage" && v.Item.Phase == "commentary" {
			return true, s.stream.Replace(v.Item.ID, v.Item.Text)
		}
	}
	return false, nil
}
