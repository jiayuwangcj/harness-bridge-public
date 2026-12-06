package authorization

import (
	"os"
	"path/filepath"
	"testing"
)

func TestBitwardenPasswordPipeAndPrivateSession(t *testing.T) {
	for _, scenario := range []struct {
		name, password, reason string
	}{
		{"success", "fixture-only", ""},
		{"wrong", "fixture-wrong", "vault_unlock_failed"},
		{"unverified", "fixture-unverified", "vault_unlock_unconfirmed"},
	} {
		t.Run(scenario.name, func(t *testing.T) {
			root := t.TempDir()
			script := `#!/bin/sh
case "$1" in
  status)
    test "$2" = --nointeraction || exit 8
    case "${BW_SESSION-}" in
      "") printf '%s' '{"status":"locked","userEmail":"fixture-private@example.invalid"}' ;;
      probe-session) printf '%s' '{"status":"unlocked"}' ;;
      invalid-session) printf '%s' '{"status":"locked"}' ;;
      *) exit 9 ;;
    esac ;;
  unlock)
    test "$*" = 'unlock --passwordfile /dev/fd/3 --raw --nointeraction' || exit 10
    test -z "${BW_SESSION-}" || exit 11
    case "$(cat /dev/fd/3)" in
      fixture-only) printf '%s' 'probe-session' ;;
      fixture-unverified) printf '%s' 'invalid-session' ;;
      *) printf '%s' 'synthetic private error' >&2; exit 12 ;;
    esac ;;
  lock)
    test -z "${BW_SESSION-}" || exit 13
    printf '%s' x >> "$BITWARDENCLI_APPDATA_DIR/locked" ;;
  *) exit 14 ;;
esac
`
			path := filepath.Join(root, "bw")
			if err := os.WriteFile(path, []byte(script), 0o700); err != nil {
				t.Fatal(err)
			}
			a := Action{Kind: "bitwarden", Program: path, Vault: root}
			password := []byte(scenario.password)
			if result := a.bitwarden(t.Context(), password); result != scenario.reason || password[0] != 0 {
				t.Fatalf("unexpected result %q", result)
			}
			locked, err := os.ReadFile(filepath.Join(root, "locked"))
			if err != nil || string(locked) != "x" {
				t.Fatal("CLI vault was not relocked", err)
			}
		})
	}
}
