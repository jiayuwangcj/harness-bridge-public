package feishu

import (
	"encoding/json"
	"os"
	"path/filepath"
	"testing"
)

func TestConnectionTelemetrySeparatesFailureAndReady(t *testing.T) {
	root := t.TempDir()
	writer := &connectionFile{directory: root}
	for _, status := range []string{"starting", "connected", "reconnecting", "connection_error", "disconnected"} {
		if err := writer.Write(status, 123); err != nil {
			t.Fatal(err)
		}
		path := filepath.Join(root, "connection.json")
		raw, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		var record map[string]any
		if json.Unmarshal(raw, &record) != nil || record["state"] != status {
			t.Fatal("connection state lost")
		}
		info, _ := os.Stat(path)
		if info.Mode().Perm() != 0600 || len(record) != 3 {
			t.Fatal("unsafe or misleading connection metadata")
		}
	}
	if err := writer.Write("connected", 0); err != nil {
		t.Fatal(err)
	}
	raw, _ := os.ReadFile(filepath.Join(root, "connection.json"))
	var record map[string]any
	_ = json.Unmarshal(raw, &record)
	if _, exists := record["error_code"]; exists {
		t.Fatal("stale error on ready state")
	}
}
