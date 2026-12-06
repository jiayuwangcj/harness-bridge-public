package privatefile

import (
	p "github.com/jiayuwangcj/harness-bridge-public/pkg/protocol"
	"os"
	"path/filepath"
)

// Write replaces a private file atomically, including a parent-directory sync.
// Callers own the directory and choose paths; models never supply either.
func Write(path string, data []byte) error {
	if !filepath.IsAbs(path) {
		return p.ErrInvalid
	}
	info, err := os.Lstat(filepath.Dir(path))
	if err != nil || !info.IsDir() || info.Mode().Perm()&0077 != 0 {
		return p.ErrInvalid
	}
	if info, err = os.Lstat(path); err == nil && (!info.Mode().IsRegular() || info.Mode().Perm()&0077 != 0) {
		return p.ErrInvalid
	} else if err != nil && !os.IsNotExist(err) {
		return p.ErrUnavailable
	}
	f, err := os.CreateTemp(filepath.Dir(path), ".private-*")
	if err != nil {
		return p.ErrUnavailable
	}
	defer os.Remove(f.Name())
	if _, err = f.Write(data); err == nil {
		err = f.Sync()
	}
	closeErr := f.Close()
	if err == nil {
		err = closeErr
	}
	if err != nil {
		return p.ErrUnavailable
	}
	if err = os.Rename(f.Name(), path); err != nil {
		return p.ErrUnavailable
	}
	dir, err := os.Open(filepath.Dir(path))
	if err != nil {
		return p.ErrUnavailable
	}
	defer dir.Close()
	if dir.Sync() != nil {
		return p.ErrUnavailable
	}
	return nil
}
