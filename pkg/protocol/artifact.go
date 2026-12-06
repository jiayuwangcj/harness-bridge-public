package protocol

import (
	"encoding/hex"
	"mime"
	"net/url"
	"path/filepath"
	"strings"
)

const ArtifactVersion = "hb.artifact.v1"
const ArtifactChunkBytes = 64 << 10
const MaxArtifactBytes int64 = 256 << 20
const MaxArtifacts = 8

// Artifact identifies immutable bytes. It never authorizes a filesystem path.
type Artifact struct {
	Version   string `json:"version"`
	ID        string `json:"id"`
	Name      string `json:"name"`
	MediaType string `json:"media_type"`
	Size      int64  `json:"size"`
	SHA256    string `json:"sha256"`
}

func ArtifactDigest(s string) bool {
	b, err := hex.DecodeString(s)
	return err == nil && len(b) == 32 && strings.ToLower(s) == s
}

func (a Artifact) Validate() error {
	if a.Version != ArtifactVersion || !ArtifactDigest(a.ID) || !ArtifactDigest(a.SHA256) || a.Size < 1 || a.Size > MaxArtifactBytes || a.Name == "" || len(a.Name) > 255 || filepath.Base(a.Name) != a.Name || strings.ContainsAny(a.Name, "\\\x00\r\n") || len(a.MediaType) > 128 || a.MediaType == "" {
		return ErrInvalid
	}
	if a.Name == "." || a.Name == ".." || strings.ContainsAny(a.MediaType, "\x00\r\n") {
		return ErrInvalid
	}
	if _, _, err := mime.ParseMediaType(a.MediaType); err != nil {
		return ErrInvalid
	}
	return nil
}

type ArtifactManifest struct {
	Version   string     `json:"version"`
	Task      string     `json:"task"`
	Attempt   string     `json:"attempt"`
	Text      string     `json:"text"`
	Artifacts []Artifact `json:"artifacts"`
	Issues    []string   `json:"issues,omitempty"`
}

type ArtifactPage struct {
	Version  string   `json:"version"`
	Artifact Artifact `json:"artifact"`
	Offset   int64    `json:"offset"`
	Data     []byte   `json:"data,omitempty"`
}

// Publications are authorized against their original task, independently of
// the current engineering agent/session or the optional public download URL.
type ArtifactPublication struct {
	Version string       `json:"version"`
	Task    string       `json:"task"`
	Attempt string       `json:"attempt"`
	Origin  Origin       `json:"origin"`
	Action  string       `json:"action"` // import, link, revoke
	Page    ArtifactPage `json:"page"`
}
type ArtifactPublicationStatus struct {
	Version  string `json:"version"`
	ID       string `json:"id"`
	Offset   int64  `json:"offset"`
	Complete bool   `json:"complete"`
	URL      string `json:"url,omitempty"`
	Expires  int64  `json:"expires,omitempty"`
	Revoked  bool   `json:"revoked,omitempty"`
}

func ValidArtifactBaseURL(raw string) bool {
	u, err := url.Parse(raw)
	return err == nil && u.Scheme == "https" && u.Host != "" && u.User == nil && u.RawQuery == "" && u.Fragment == "" && !strings.Contains(u.Path, "..")
}
