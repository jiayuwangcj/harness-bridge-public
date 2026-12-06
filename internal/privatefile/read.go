// Package privatefile validates administrator-owned secret files without exposing contents.
package privatefile

import (
	"fmt"
	"io"
	"os"
	"path/filepath"
)

func Read(path string) ([]byte, error) {
	return ReadLimited(path, 1<<20)
}

// ReadLimited keeps growing execution journals separate from the much smaller
// credential limit. The bound is chosen by the host, never by a model argument.
func ReadLimited(path string, limit int64) ([]byte, error) {
	if !filepath.IsAbs(path) {
		return nil, fmt.Errorf("private file path must be absolute")
	}
	info, err := os.Lstat(path)
	if err != nil {
		return nil, fmt.Errorf("private file unavailable")
	}
	if limit < 1 || !info.Mode().IsRegular() || info.Mode().Perm()&0077 != 0 || info.Size() > limit {
		return nil, fmt.Errorf("private file requires mode 0600 and a regular bounded file")
	}
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	raw, err := io.ReadAll(io.LimitReader(f, limit+1))
	if int64(len(raw)) > limit {
		return nil, fmt.Errorf("private file exceeds limit")
	}
	return raw, err
}
