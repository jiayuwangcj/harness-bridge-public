package protocol

import (
	"encoding/hex"
	"encoding/json"
	"regexp"
)

const ContextVersion = "hb.context.v1"
const MaxContextBytes = 32 << 20
const ContextChunkBytes = 32 << 10

// Records are observable native messages/events in chronological order. Their
// text is never summarized, rewritten or silently dropped to meet an RPC limit.
type ContextSnapshot struct {
	Version   string            `json:"version"`
	Workspace string            `json:"workspace"`
	Path      string            `json:"path"`
	Format    string            `json:"format"`
	Records   []json.RawMessage `json:"records"`
}
type ContextRef struct {
	ID     string `json:"id"`
	Digest string `json:"digest"`
}
type ContextPage struct {
	Version   string `json:"version"`
	ID        string `json:"id"`
	Digest    string `json:"digest"`
	Format    string `json:"format"`
	Workspace string `json:"workspace"`
	Path      string `json:"path"`
	Offset    int    `json:"offset"`
	Total     int    `json:"total"`
	Data      []byte `json:"data"`
	Complete  bool   `json:"complete"`
}

var contextID = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9_-]{0,127}$`)

func ValidContextID(id string) bool { return contextID.MatchString(id) }
func ValidContextDigest(value string) bool {
	b, e := hex.DecodeString(value)
	return e == nil && len(b) == 32
}

// TaskPage freezes an ordinal ceiling on the first page. Native history and HB
// task observations have separate sources; neither is truncated by /ps limits.
type TaskPage struct {
	Version  string `json:"version"`
	Tasks    []Task `json:"tasks"`
	Next     int64  `json:"next"`
	Until    int64  `json:"until"`
	Complete bool   `json:"complete"`
}
