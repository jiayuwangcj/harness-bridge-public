// Package artifact owns immutable, explicitly referenced task output files.
// It has no dependency on a model, chat platform, node transport or Hub.
package artifact

import (
	"net/url"
	"path/filepath"
	"regexp"
	"strings"
)

var markdownLink = regexp.MustCompile(`!?\[[^\]\n]*\]\((?:<[^>\n]+>|[^\s)]+)(?:\s+"[^"\n]*")?\)`)

// TransformLinks deliberately leaves fenced and inline code unchanged. It is
// shared by capture and rendering; arbitrary prose paths are never exported.
func TransformLinks(text string, transform func(full, label, target string, image bool) string) string {
	lines := strings.SplitAfter(text, "\n")
	fence := ""
	for i, line := range lines {
		trim := strings.TrimLeft(line, " \t")
		if strings.HasPrefix(trim, "```") || strings.HasPrefix(trim, "~~~") {
			marker := strings.Repeat(trim[:1], len(trim)-len(strings.TrimLeft(trim, trim[:1])))
			if fence == "" {
				fence = marker
			} else if strings.HasPrefix(marker, fence) && strings.TrimSpace(trim[len(marker):]) == "" {
				fence = ""
			}
			continue
		}
		if fence != "" {
			continue
		}
		var out strings.Builder
		for pos := 0; pos < len(line); {
			if line[pos] == '`' {
				end := pos + 1
				for end < len(line) && line[end] == '`' {
					end++
				}
				if close := strings.Index(line[end:], line[pos:end]); close >= 0 {
					stop := end + close + end - pos
					out.WriteString(line[pos:stop])
					pos = stop
					continue
				}
			}
			loc := markdownLink.FindStringIndex(line[pos:])
			if loc == nil {
				out.WriteString(line[pos:])
				break
			}
			// Process code before a later match on the next iteration.
			if loc[0] > 0 {
				step := loc[0]
				if code := strings.IndexByte(line[pos:pos+step], '`'); code >= 0 {
					step = code
				}
				if step == 0 {
					out.WriteByte(line[pos])
					pos++
					continue
				}
				out.WriteString(line[pos : pos+step])
				pos += step
				continue
			}
			full := line[pos : pos+loc[1]]
			image := strings.HasPrefix(full, "!")
			start := strings.IndexByte(full, '[')
			middle := strings.Index(full, "](")
			target := full[middle+2 : len(full)-1]
			if strings.HasPrefix(target, "<") {
				target = strings.SplitN(target[1:], ">", 2)[0]
			} else {
				target = strings.SplitN(target, " ", 2)[0]
			}
			out.WriteString(transform(full, full[start+1:middle], target, image))
			pos += loc[1]
		}
		lines[i] = out.String()
	}
	return strings.Join(lines, "")
}

func LocalReference(target string) (string, bool) {
	u, err := url.Parse(target)
	if err != nil || u.Host != "" || u.RawQuery != "" || u.Fragment != "" || (u.Scheme != "" && u.Scheme != "sandbox" && u.Scheme != "file") {
		return "", false
	}
	path, err := url.PathUnescape(u.EscapedPath())
	return path, err == nil && path != "" && !strings.HasSuffix(path, "/")
}

func HasLocalLinks(text string) bool {
	found := false
	TransformLinks(text, func(full, _, target string, _ bool) string {
		path, local := LocalReference(target)
		found = found || local && !strings.Contains(filepath.Base(path), ":") || strings.HasPrefix(target, "hb-artifact:")
		return full
	})
	return found
}
