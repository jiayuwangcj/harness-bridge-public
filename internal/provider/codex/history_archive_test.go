package codex

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/jiayuwangcj/harness-bridge-public/pkg/port"
	p "github.com/jiayuwangcj/harness-bridge-public/pkg/protocol"
)

func TestLargeToolsRefreshArchivesVerbatimAndRecoversWithoutReplay(t *testing.T) {
	for _, lost := range []bool{false, true} {
		t.Run(map[bool]string{false: "confirmed", true: "lost_import_response"}[lost], func(t *testing.T) {
			s, in, config, store := fixture(t)
			first, err := s.Execute(t.Context(), in)
			if err != nil || first.State != p.Succeeded {
				t.Fatal(err)
			}
			s.Close()
			old := readFake(t, store)
			thread := old.Threads[first.Result.NativeSession]
			thread.Turns[0].Items = append(thread.Turns[0].Items, nativeItem{Type: "agentMessage", Text: strings.Repeat("历史原文 synthetic-tool-observation\n", 100000)})
			old.Threads[thread.ID] = thread
			if err = os.WriteFile(store, mustJSON(old), 0600); err != nil {
				t.Fatal(err)
			}
			original := p.Fingerprint(thread)
			calls := 0
			next := input(in, "new user input")
			next.Task.ID, next.Task.Attempt = "next-task", "next-attempt"
			next.Task.Order++
			t.Setenv("HB_CODEX_TEST_LOST_INJECT", map[bool]string{false: "", true: "1"}[lost])
			provider, err := New(config)
			if err != nil {
				t.Fatal(err)
			}
			s = provider.(*Provider)
			s.tools = []port.ToolSource{toolSource{&calls}}
			defer s.Close()
			out, err := s.Execute(t.Context(), next)
			if lost {
				if err == nil {
					t.Fatal("lost import was falsely confirmed")
				}
			} else if err != nil || out.State != p.Succeeded {
				t.Fatal("large history refresh failed", err, out.Result.ErrorCode)
			}
			state := readFake(t, store)
			if p.Fingerprint(state.Threads[thread.ID]) != original || state.Injections != 1 || calls != 0 {
				t.Fatal("original history changed or historical tools replayed")
			}
			files, err := filepath.Glob(filepath.Join(s.config.StateDir, "history", "*.json"))
			if err != nil || len(files) != 1 {
				t.Fatal("missing complete archive", err)
			}
			archived, err := os.ReadFile(files[0])
			if err != nil || len(archived) <= 2<<20 {
				t.Fatal("archive truncated", err)
			}
			var snapshot struct {
				Turns []nativeTurn `json:"turns"`
			}
			if json.Unmarshal(archived, &snapshot) != nil || p.Fingerprint(snapshot.Turns) != p.Fingerprint(thread.Turns) {
				t.Fatal("archive is not the complete original transcript")
			}
			info, _ := os.Stat(files[0])
			if info.Mode().Perm() != 0600 {
				t.Fatal("history file is not private")
			}
			var injection struct {
				Items []struct {
					Content []struct {
						Text string `json:"text"`
					} `json:"content"`
				} `json:"items"`
			}
			for _, setting := range state.Settings {
				var candidate struct {
					Items []struct {
						Content []struct {
							Text string `json:"text"`
						} `json:"content"`
					} `json:"items"`
				}
				if json.Unmarshal(setting, &candidate) == nil && len(candidate.Items) > 0 {
					injection = candidate
				}
			}
			if len(injection.Items) != 1 || len(injection.Items[0].Content[0].Text) > 4096 || !strings.Contains(injection.Items[0].Content[0].Text, files[0]) {
				t.Fatal("full history was injected into the model or reference missing")
			}
			s.Close()
			v, err := New(config)
			if err != nil {
				t.Fatal(err)
			}
			fresh := v.(*Provider)
			defer fresh.Close()
			fresh.tools = []port.ToolSource{toolSource{&calls}}
			out, err = fresh.Reconcile(t.Context(), next)
			if err != nil || lost && (out.State != p.Failed || out.Result.ErrorCode != "codex_preparation_interrupted_no_new_input") || !lost && out.State != p.Succeeded {
				t.Fatal("new caller could not reconcile original outcome", err, out.Result.ErrorCode)
			}
			if after := readFake(t, store); after.Starts != state.Starts || after.Injections != state.Injections {
				t.Fatal("recovery repeated inference or import")
			}
			foreign := next
			foreign.Task.Request.Origin.App = "other-app"
			if _, err = fresh.Reconcile(t.Context(), foreign); err == nil {
				t.Fatal("recovery crossed origin")
			}
			t.Setenv("HB_CODEX_TEST_LOST_INJECT", "")
			next.Task.ID, next.Task.Attempt = "new-request-after-recovery", "new-request-attempt"
			next.Task.Order++
			out, err = fresh.Execute(t.Context(), next)
			if err != nil || out.State != p.Succeeded || calls != 0 {
				t.Fatal("new user request blocked after recovery", err)
			}
			if len(readFake(t, store).Threads[thread.ID].Turns) != len(thread.Turns) {
				t.Fatal("old task was replayed")
			}
		})
	}
}

func TestHistoryArchiveScopeIntegrityAndWriteFailure(t *testing.T) {
	s, in, _, _ := fixture(t)
	ss := s.boundSession(in.Task.Request.Origin, in.Task.Request.Session, in.Workspace)
	raw := json.RawMessage(mustJSON(map[string]string{"text": strings.Repeat("archive原文", 10000)}))
	ref, err := s.historyImport(raw, ss, "old-thread")
	if err != nil {
		t.Fatal(err)
	}
	var v struct{ Path, SHA256 string }
	if json.Unmarshal(ref, &v) != nil {
		t.Fatal("invalid archive reference")
	}
	sum := sha256.Sum256(raw)
	if v.SHA256 != hex.EncodeToString(sum[:]) {
		t.Fatal("wrong digest")
	}
	other := *ss
	other.ID, other.Scope = "other-session", "other-origin"
	second, err := s.historyImport(raw, &other, "old-thread")
	if err != nil || string(second) == string(ref) {
		t.Fatal("archive paths crossed session/origin")
	}
	if err = os.WriteFile(v.Path, []byte(`{"corrupted":true}`), 0600); err != nil {
		t.Fatal(err)
	}
	if _, err = s.historyImport(raw, ss, "old-thread"); err == nil {
		t.Fatal("corrupt archive was overwritten")
	}
	if data, _ := os.ReadFile(v.Path); string(data) != `{"corrupted":true}` {
		t.Fatal("corrupt evidence modified")
	}
	if err = os.Remove(v.Path); err != nil {
		t.Fatal(err)
	}
	if err = os.Symlink(filepath.Join(s.config.StateDir, "registry.json"), v.Path); err != nil {
		t.Fatal(err)
	}
	if _, err = s.historyImport(raw, ss, "old-thread"); err == nil {
		t.Fatal("symlink archive accepted")
	}
	if err = os.Remove(v.Path); err != nil {
		t.Fatal(err)
	}
	if err = os.Chmod(filepath.Dir(v.Path), 0755); err != nil {
		t.Fatal(err)
	}
	if _, err = s.historyImport(raw, ss, "old-thread"); err == nil {
		t.Fatal("public archive directory accepted")
	}
}
