package textstream

import (
	"errors"
	p "github.com/jiayuwangcj/harness-bridge-public/pkg/protocol"
	"strings"
	"testing"
	"time"
)

func TestCoalescesDeltasPreservesMarkdownAndFlushesCompletion(t *testing.T) {
	now := time.Now()
	var out []p.Result
	s := Stream{Clock: func() time.Time { return now }, Observe: func(r p.Result) error { out = append(out, r); return r.Validate() }}
	for _, text := range []string{"**", "正文", "**\n", "```go\n", `fmt.Println("\n")`, "\n```"} {
		if err := s.Append("1", text, false); err != nil {
			t.Fatal(err)
		}
	}
	if len(out) != 1 {
		t.Fatalf("fragment messages: %d", len(out))
	}
	now = now.Add(time.Second)
	if err := s.Append("1", "\n结尾", false); err != nil {
		t.Fatal(err)
	}
	if err := s.Append("2", "下一段", true); err != nil {
		t.Fatal(err)
	}
	if len(out) != 3 || out[2].Preview.Text != "**正文**\n```go\n"+`fmt.Println("\n")`+"\n```\n结尾\n\n下一段" {
		t.Fatalf("bad cumulative output: %+v", out)
	}
	for _, r := range out {
		if r.Progress != "" || len(r.Output) != 0 {
			t.Fatal("preview entered final/commentary path")
		}
	}
}

func TestPreviewBoundAndNoFinalMutation(t *testing.T) {
	var out p.Result
	calls := 0
	s := Stream{Observe: func(r p.Result) error { out = r; calls++; return r.Validate() }}
	if err := s.Append("1", strings.Repeat("中\n\"", 20000), true); err != nil {
		t.Fatal(err)
	}
	if err := s.Append("2", "ignored", true); err != nil {
		t.Fatal(err)
	}
	if calls != 1 || !strings.HasSuffix(out.Preview.Text, "完整内容见最终回复。") {
		t.Fatal("unbounded preview")
	}
	if err := s.Flush(); err != nil || calls != 1 {
		t.Fatal("duplicate flush")
	}
}

func TestFlushRetriesOnlyUncommittedObservation(t *testing.T) {
	errWant := errors.New("journal offline")
	fail := true
	calls := 0
	s := Stream{Observe: func(r p.Result) error {
		calls++
		if fail {
			return errWant
		}
		return nil
	}}
	if err := s.Append("1", "draft", false); !errors.Is(err, errWant) {
		t.Fatal(err)
	}
	fail = false
	if err := s.Flush(); err != nil {
		t.Fatal(err)
	}
	if err := s.Replace("1", "corrected **text**\n"); err != nil {
		t.Fatal(err)
	}
	if calls != 3 || s.sent != "corrected **text**\n" {
		t.Fatal("completion readback ignored")
	}
}
