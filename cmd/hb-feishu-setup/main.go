// hb-feishu-setup receives identity metadata for manual allowlist onboarding.
// It cannot submit tasks, invoke a model, send messages, or activate identities.
package main

import (
	"context"
	"flag"
	"fmt"
	"github.com/jiayuwangcj/harness-bridge-public/internal/frontend/feishu"
	"os"
	"os/signal"
	"syscall"
)

func main() {
	credentials := flag.String("credentials", "", "absolute path to private app_id/app_secret JSON")
	state := flag.String("state", "", "absolute path to private setup state directory")
	frontend := flag.String("frontend", "feishu-main", "local frontend identity for candidate routes")
	flag.Parse()
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := feishu.RunSetup(ctx, feishu.SetupConfig{Credentials: *credentials, StateDir: *state, Frontend: *frontend}); err != nil {
		fmt.Fprintln(os.Stderr, "hb-feishu-setup: configuration or connection unavailable; no private details logged")
		os.Exit(1)
	}
}
