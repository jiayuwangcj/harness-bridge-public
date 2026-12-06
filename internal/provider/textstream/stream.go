package textstream

import (
	"strings"
	"time"
	"unicode/utf8"

	p "github.com/jiayuwangcj/harness-bridge-public/pkg/protocol"
)

type Stream struct {
	Observe               func(p.Result) error
	Clock                 func() time.Time
	base, block, id, sent string
	last                  time.Time
	full                  bool
}

func (s *Stream) Append(id, text string, complete bool) error {
	if s.full || id == "" || !utf8.ValidString(text) {
		return nil
	}
	if s.id != id {
		if s.block != "" {
			s.base += s.block + "\n\n"
		}
		s.id, s.block = id, ""
	}
	if p.ValidPreview(s.base + s.block + text + "\n\n…完整内容见最终回复。") {
		s.block += text
	} else {
		for _, r := range text {
			if !p.ValidPreview(s.base + s.block + string(r) + "\n\n…完整内容见最终回复。") {
				break
			}
			s.block += string(r)
		}
		s.block += "\n\n…完整内容见最终回复。"
		s.full = true
	}
	return s.flush(complete || s.full)
}

func (s *Stream) Replace(id, text string) error {
	if s.full || id == "" || !utf8.ValidString(text) {
		return nil
	}
	if s.id == id {
		s.block = ""
	}
	return s.Append(id, text, true)
}

func (s *Stream) flush(force bool) error {
	if s.Observe == nil {
		return nil
	}
	text := s.base + s.block
	if strings.TrimSpace(text) == "" || text == s.sent {
		return nil
	}
	now := time.Now()
	if s.Clock != nil {
		now = s.Clock()
	}
	if !force && !s.last.IsZero() && now.Sub(s.last) < time.Second {
		return nil
	}
	if err := s.Observe(p.Result{OutputSource: "model", Phase: "running", Preview: &p.TextPreview{Text: text}}); err != nil {
		return err
	}
	s.sent, s.last = text, now
	return nil
}

func (s *Stream) Flush() error { return s.flush(true) }
