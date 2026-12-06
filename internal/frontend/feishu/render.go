package feishu

import (
	"context"
	"encoding/json"
	"fmt"
	p "github.com/jiayuwangcj/harness-bridge-public/pkg/protocol"
	"strings"
)

type sendError struct {
	Code            int
	MissingImageKey bool
	Classification  string
}

func (e *sendError) Error() string { return fmt.Sprintf("feishu_%s_api_%d", e.Classification, e.Code) }
func (e *sendError) Unwrap() error { return p.ErrUnavailable }

// External image URLs are not Feishu image_keys. Keep them as links, without
// fetching resources or claiming image support. Fenced/inline code stays exact.
func imageLinks(text string) string {
	lines := strings.SplitAfter(text, "\n")
	fence := byte(0)
	fenceLen := 0
	for i, line := range lines {
		trim := strings.TrimLeft(line, " \t")
		if len(trim) >= 3 && (trim[0] == '`' || trim[0] == '~') {
			run := 0
			for run < len(trim) && trim[run] == trim[0] {
				run++
			}
			if fence != 0 && trim[0] == fence && run >= fenceLen && strings.TrimSpace(trim[run:]) == "" {
				fence = 0
				continue
			}
			if fence == 0 && run >= 3 {
				fence = trim[0]
				fenceLen = run
				continue
			}
		}
		if fence != 0 {
			continue
		}
		var out strings.Builder
		for pos := 0; pos < len(line); {
			if line[pos] == '`' {
				end := pos
				for end < len(line) && line[end] == '`' {
					end++
				}
				marker := line[pos:end]
				if close := strings.Index(line[end:], marker); close >= 0 {
					stop := end + close + len(marker)
					out.WriteString(line[pos:stop])
					pos = stop
					continue
				}
			}
			if line[pos] == '!' && pos+1 < len(line) && line[pos+1] == '[' {
				pos++
				continue
			}
			out.WriteByte(line[pos])
			pos++
		}
		lines[i] = out.String()
	}
	return strings.Join(lines, "")
}
func renderCard(text string, version int) string {
	text = strings.ReplaceAll(strings.ReplaceAll(text, "<at", "&lt;at"), "<img", "&lt;img")
	if version == 1 {
		text = imageLinks(text)
	}
	if version == 2 {
		linked := imageLinks(text)
		if strings.Contains(linked, "![") {
			// Feishu's legacy Markdown component also parses image syntax
			// inside inline code. Use literal text rather than corrupt code.
			raw, _ := json.Marshal(map[string]any{"elements": []any{map[string]any{"tag": "div", "text": map[string]string{"tag": "plain_text", "content": text}}}})
			return string(raw)
		}
		text = linked
	}
	raw, _ := json.Marshal(map[string]any{"elements": []any{map[string]string{"tag": "markdown", "content": text}}})
	return string(raw)
}

// New model replies use Card JSON 2.0: the 1.0 Markdown component does not
// render tables. Keep renderCard unchanged for historical delivery retries and
// existing interactive cards. In 2.0, code is parsed as standard Markdown, so
// literal image examples inside code need not downgrade the whole reply to text.
func renderMarkdownCard(text string) string {
	text = strings.ReplaceAll(strings.ReplaceAll(text, "<at", "&lt;at"), "<img", "&lt;img")
	raw, _ := json.Marshal(map[string]any{
		"schema": "2.0",
		"body": map[string]any{"elements": []any{
			map[string]string{"tag": "markdown", "content": imageLinks(text)},
		}},
	})
	return string(raw)
}

// Old pending rows retain their original payload/UUID. Migrate only after the
// exact legacy request is explicitly rejected for missing image_key. No network
// ambiguity, unrelated card error, expiry, target change or inference replay is
// treated as permission to rewrite a delivery. Preserve an audit of the change.
func (f *Frontend) repairRendering(ctx context.Context, id, oldFingerprint, newFingerprint string, sourceVersion int, now int64) error {
	tx, err := f.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if _, err = tx.ExecContext(ctx, "INSERT INTO hb_feishu_render_repairs(id,old_fingerprint,new_fingerprint,reason,created) VALUES(?,?,?,'feishu_230099_missing_image_key',?) ON CONFLICT DO NOTHING", p.Key(id, fmt.Sprint(sourceVersion), "2"), oldFingerprint, newFingerprint, now); err != nil {
		return err
	}
	result, err := tx.ExecContext(ctx, "UPDATE hb_feishu_sent SET fingerprint=?,render_version=2 WHERE id=? AND fingerprint=? AND render_version=? AND sent=0", newFingerprint, id, oldFingerprint, sourceVersion)
	if err != nil {
		return err
	}
	count, err := result.RowsAffected()
	if err != nil || count != 1 {
		return p.ErrConflict
	}
	if err = tx.Commit(); err != nil {
		return err
	}
	// A later delivery pass sends the fixed payload, preserving the same UUID.
	return p.ErrUnavailable
}
