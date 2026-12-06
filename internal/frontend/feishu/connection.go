package feishu

import (
	"encoding/json"
	"os"
	"path/filepath"
	"sync"
	"time"
)

// connectionFile is process-local SDK connection telemetry. It contains no
// credentials or user identities and never implies successful task delivery.
type connectionFile struct {
	mu        sync.Mutex
	directory string
}

func (c *connectionFile) Write(state string, code int) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	file, err := os.CreateTemp(c.directory, ".connection-*")
	if err != nil {
		return err
	}
	defer os.Remove(file.Name())
	status := struct {
		State     string    `json:"state"`
		Updated   time.Time `json:"updated"`
		ErrorCode int       `json:"error_code,omitempty"`
	}{state, time.Now().UTC(), code}
	if err = json.NewEncoder(file).Encode(status); err != nil {
		file.Close()
		return err
	}
	if err = file.Sync(); err != nil {
		file.Close()
		return err
	}
	if err = file.Close(); err != nil {
		return err
	}
	return os.Rename(file.Name(), filepath.Join(c.directory, "connection.json"))
}
