package app_test

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"testing"

	"github.com/jiayuwangcj/harness-bridge-public/internal/app"
	p "github.com/jiayuwangcj/harness-bridge-public/pkg/protocol"
)

func TestPrivateConfigurationAndDefaultDirectMode(t *testing.T) {
	path := filepath.Join(t.TempDir(), "config.json")
	raw := []byte(`{"version":"hb.config.v1"}`)
	if err := os.WriteFile(path, raw, 0600); err != nil {
		t.Fatal(err)
	}
	c, err := app.Load(path)
	if err != nil {
		t.Fatal(err)
	}
	if c.Mode != "direct" {
		t.Fatal("default mode requires a hub")
	}
	if err := os.Chmod(path, 0644); err != nil {
		t.Fatal(err)
	}
	if _, err := app.Load(path); err == nil {
		t.Fatal("accepted public credential configuration")
	}
}
func TestUnsupportedModeNeverFallsBack(t *testing.T) {
	c := app.Config{Mode: "unknown-mode", StateDir: filepath.Join(t.TempDir(), "state")}
	if !errors.Is(app.New().Run(context.Background(), c), p.ErrUnsupported) {
		t.Fatal("unknown mode did not fail explicitly")
	}
	if _, err := os.Stat(c.StateDir); !os.IsNotExist(err) {
		t.Fatal("unknown mode created local execution state")
	}
}
func TestConfigurationRejectsUnknownFields(t *testing.T) {
	path := filepath.Join(t.TempDir(), "config.json")
	raw, _ := json.Marshal(map[string]any{"version": "hb.config.v1", "unexpected": true})
	if err := os.WriteFile(path, raw, 0600); err != nil {
		t.Fatal(err)
	}
	if _, err := app.Load(path); !errors.Is(err, p.ErrInvalid) {
		t.Fatal("configuration typo was ignored")
	}
}
