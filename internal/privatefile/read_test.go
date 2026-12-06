package privatefile

import (
	"os"
	"path/filepath"
	"testing"
)

func TestJournalBoundDoesNotWidenCredentialAccess(t *testing.T) {
	path := filepath.Join(t.TempDir(), "private-state")
	data := make([]byte, 1100000)
	if err := os.WriteFile(path, data, 0600); err != nil {
		t.Fatal(err)
	}
	if _, err := Read(path); err == nil {
		t.Fatal("credential bound widened")
	}
	if raw, err := ReadLimited(path, 2<<20); err != nil || len(raw) != len(data) {
		t.Fatal("bounded journal read failed", err)
	}
	if err := os.Chmod(path, 0644); err != nil {
		t.Fatal(err)
	}
	if _, err := ReadLimited(path, 2<<20); err == nil {
		t.Fatal("journal permissions ignored")
	}
}
