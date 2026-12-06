package claudecode

import (
	"encoding/json"
	"errors"
	"os"
	"strings"
	"testing"

	p "github.com/jiayuwangcj/harness-bridge-public/pkg/protocol"
)

func TestAutoCompactWindowReachesIsolatedWorkerEnvironment(t *testing.T) {
	for _, tc := range []struct {
		name, env, want string
		explicit        int
	}{
		{"default", "", "786432", 0},
		{"shell", "650000", "650000", 0},
		{"node-config", "650000", "700000", 700000},
		{"minimum", "100000", "100000", 0},
		{"maximum", "1000000", "1000000", 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Setenv("CLAUDE_CODE_AUTO_COMPACT_WINDOW", tc.env)
			// Keep unrelated model/credential/disable settings out of the worker.
			t.Setenv("DISABLE_AUTO_COMPACT", "1")
			t.Setenv("DISABLE_COMPACT", "1")
			s, c, in, counter := fixture(t, "compact-env")
			_ = s.Close()
			c.AutoCompactWindow = tc.explicit
			raw, _ := json.Marshal(c)
			provider, err := New(raw)
			if err != nil {
				t.Fatal(err)
			}
			defer provider.(*Provider).Close()
			s = provider.(*Provider)
			env, err := s.environment(s.config.Model)
			if err != nil {
				t.Fatal(err)
			}
			if !strings.Contains("\n"+strings.Join(env, "\n")+"\n", "\nCLAUDE_CODE_AUTO_COMPACT_WINDOW="+tc.want+"\n") {
				t.Fatal("compact window was filtered out of the actual worker environment")
			}
			for _, value := range env {
				if strings.HasPrefix(value, "DISABLE_AUTO_COMPACT=") || strings.HasPrefix(value, "DISABLE_COMPACT=") {
					t.Fatal("unrelated shell setting disabled managed compaction")
				}
			}
			out, err := s.Execute(t.Context(), in)
			if err != nil || out.State != p.Succeeded || countCalls(counter) != 1 {
				t.Fatal("compaction configuration altered task admission", err)
			}
			observed, err := os.ReadFile(counter)
			if err != nil || !strings.Contains(string(observed), "compact="+tc.want+"\n") {
				t.Fatal("native worker did not receive the resolved compaction window", err)
			}
		})
	}
}

func TestInvalidAutoCompactWindowRejectedBeforeWorkerStarts(t *testing.T) {
	s, c, _, counter := fixture(t, "normal")
	_ = s.Close()
	for _, value := range []string{"nonsense", "786k", "99999", "1000001", "-1", "0"} {
		t.Run(value, func(t *testing.T) {
			t.Setenv("CLAUDE_CODE_AUTO_COMPACT_WINDOW", value)
			raw, _ := json.Marshal(c)
			if provider, err := New(raw); !errors.Is(err, p.ErrInvalid) {
				if provider != nil {
					_ = provider.(*Provider).Close()
				}
				t.Fatal("invalid token count did not fail before execution", err)
			}
		})
	}
	_ = os.Remove(counter)
	for _, value := range []int{-1, 99999, 1000001} {
		c.AutoCompactWindow = value
		raw, _ := json.Marshal(c)
		if _, err := New(raw); !errors.Is(err, p.ErrInvalid) {
			t.Fatal("invalid explicit window accepted", err)
		}
	}
	if countCalls(counter) != 0 {
		t.Fatal("configuration validation started a native run")
	}
}
