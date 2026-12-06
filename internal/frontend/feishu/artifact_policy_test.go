package feishu

import (
	"bytes"
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	p "github.com/jiayuwangcj/harness-bridge-public/pkg/protocol"
)

func TestImageDeliveryUsesStrict10MBThresholdWithoutUserCommands(t *testing.T) {
	for _, size := range []int{9_999_999, 10_000_000, 10_000_001} {
		t.Run(fmt.Sprint(size), func(t *testing.T) {
			cfg, cl, sender, f, png := artifactFrontendFixture(t)
			defer f.Close()
			data := append(png, make([]byte, size-len(png))...)
			if err := os.WriteFile(filepath.Join(cfg.StateDir, "screenshot.png"), data, 0600); err != nil {
				t.Fatal(err)
			}
			if size < 10_000_000 {
				// Native delivery must be independent of gateway availability.
				cl.gateway = nil
			}
			if _, err := f.queueArtifacts(t.Context(), cl.task); err != nil {
				t.Fatal(err)
			}
			if err := f.ArtifactsOnce(t.Context()); err != nil {
				t.Fatal(err)
			}
			job, state := artifactState(t, f, cl.task)
			if state != "done" || len(job.Files) != 1 {
				t.Fatal("automatic delivery failed", state)
			}
			file := job.Files[0]
			if size < 10_000_000 {
				if sender.uploads != 1 || sender.sends != 1 || sender.kinds[0] != "image" || file.URL != "" || !bytes.Equal(sender.uploaded, data) {
					t.Fatal("small image was not sent directly")
				}
			} else {
				if sender.uploads != 0 || sender.sends != 0 || file.Delivery != "link" || file.URL == "" || file.LinkNotice == "" {
					t.Fatal("large image did not use proxy exclusively")
				}
				rows, err := f.db.Query("SELECT text FROM hb_feishu_receipts")
				if err != nil {
					t.Fatal(err)
				}
				defer rows.Close()
				for rows.Next() {
					var text string
					if err = rows.Scan(&text); err != nil {
						t.Fatal(err)
					}
					if strings.Contains(text, "/artifacts") || strings.Contains(text, cl.task.ID) || !strings.Contains(text, file.URL) {
						t.Fatal("link notice exposed internal retrieval commands or task handles")
					}
				}
			}
			if err := f.Close(); err != nil {
				t.Fatal(err)
			}
			fresh, err := Open(t.Context(), cfg, cl, func(context.Context, string, string, bool, string) error { return nil })
			if err != nil {
				t.Fatal(err)
			}
			defer fresh.Close()
			fresh.artifactSender = sender
			foreign := Inbound{Request: cl.task.Request}
			foreign.Request.Origin.App = "another-app"
			receipt := &dialogueReceipt{}
			if err = fresh.artifactsControl(context.WithValue(t.Context(), dialogueReceiptKey{}, receipt), "foreign", foreign, []string{"recover"}); err != nil || !receipt.Rejected {
				t.Fatal("recovery crossed instance")
			}
			if err = fresh.artifactsControl(t.Context(), "new-caller-recovery", Inbound{Request: cl.task.Request}, []string{"recover"}); err != nil {
				t.Fatal(err)
			}
			if err = fresh.ArtifactsOnce(t.Context()); err != nil {
				t.Fatal(err)
			}
			if size < 10_000_000 && sender.sends != 1 || size >= 10_000_000 && sender.sends != 0 || cl.submissions != 0 {
				t.Fatal("new caller repeated native send or engineering task")
			}
		})
	}
}

func TestImageDeliveryFailuresGiveNaturalLanguageGuidance(t *testing.T) {
	_, cl, _, f, _ := artifactFrontendFixture(t)
	defer f.Close()
	cl.sourceOffline = true
	if _, err := f.queueArtifacts(t.Context(), cl.task); err != nil {
		t.Fatal(err)
	}
	if err := f.ArtifactsOnce(t.Context()); err != nil {
		t.Fatal(err)
	}
	var text string
	if err := f.db.QueryRow("SELECT text FROM hb_feishu_receipts ORDER BY rowid DESC LIMIT 1").Scan(&text); err != nil {
		t.Fatal(err)
	}
	if strings.Contains(text, "/artifacts") || strings.Contains(text, cl.task.ID) || !strings.Contains(text, "重新发送") {
		t.Fatal("failure requires a user command")
	}
	if strings.Contains(agentHelp, "/artifacts") {
		t.Fatal("internal artifact commands remain in normal help")
	}
	ref := p.Artifact{MediaType: "image/webp", Size: 1024}
	if f.nativeArtifactKind(t.Context(), cl.task, ref) != "image" {
		t.Fatal("supported small image treated as a file")
	}
	ref.MediaType = "image/svg+xml"
	if f.nativeArtifactKind(t.Context(), cl.task, ref) != "" {
		t.Fatal("unsupported native image did not use proxy")
	}
}
