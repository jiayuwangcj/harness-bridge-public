package feishu

import (
	"strings"
	"unicode/utf8"
)

type fenceState struct {
	marker  string
	opening string
}

func updateFence(state fenceState, text string) fenceState {
	for _, line := range strings.Split(text, "\n") {
		trim := strings.TrimLeft(line, " \t")
		if len(trim) < 3 || trim[0] != '`' && trim[0] != '~' {
			continue
		}
		i := 0
		for i < len(trim) && trim[i] == trim[0] {
			i++
		}
		if i < 3 {
			continue
		}
		if state.marker == "" {
			state = fenceState{marker: trim[:i], opening: trim}
			if len(state.opening) > 80 {
				state.opening = state.marker
			}
		} else if trim[0] == state.marker[0] && i >= len(state.marker) && strings.TrimSpace(trim[i:]) == "" {
			state = fenceState{}
		}
	}
	return state
}
func split(text string, maxBytes int) []string {
	if maxBytes < 128 {
		return splitRaw(text, maxBytes)
	}
	var out []string
	state := fenceState{}
	for text != "" {
		prefix := ""
		if state.marker != "" {
			prefix = state.opening + "\n"
		}
		budget := maxBytes - len(prefix) - 96
		if budget < 4 {
			budget = maxBytes / 2
			prefix = ""
			state = fenceState{}
		}
		cut := min(len(text), budget)
		for cut > 0 && cut < len(text) && !utf8.RuneStart(text[cut]) {
			cut--
		}
		if cut < len(text) {
			candidate := text[:cut]
			floor := cut / 2
			if i := strings.LastIndex(candidate, "\n\n"); i >= floor {
				cut = i + 2
			} else if i = strings.LastIndex(candidate, "\n"); i >= floor {
				cut = i + 1
			} else if i = strings.LastIndexAny(candidate, " \t"); i >= floor {
				cut = i + 1
			}
			// Keep an ordinary Markdown link together whenever it fits in a card.
			if open := strings.LastIndex(text[:cut], "["); open > 0 {
				if close := strings.Index(text[open:], ")"); close >= 0 && open+close >= cut && close+1 <= budget {
					cut = open
				}
			}
		}
		if cut == 0 {
			_, cut = utf8.DecodeRuneInString(text)
		}
		body := text[:cut]
		state = updateFence(state, body)
		piece := prefix + body
		if state.marker != "" {
			piece += "\n" + state.marker
		}
		if len(piece) > maxBytes {
			out = append(out, splitRaw(prefix+body, maxBytes)...)
			state = fenceState{}
		} else {
			out = append(out, piece)
		}
		text = text[cut:]
	}
	return out
}
func splitRaw(text string, maxBytes int) []string {
	maxBytes = max(maxBytes, 4)
	var out []string
	var b strings.Builder
	for _, r := range text {
		if b.Len()+utf8.RuneLen(r) > maxBytes {
			out = append(out, b.String())
			b.Reset()
		}
		b.WriteRune(r)
	}
	if b.Len() > 0 {
		out = append(out, b.String())
	}
	return out
}
