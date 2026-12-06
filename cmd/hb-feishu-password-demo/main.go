package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"os"
	"time"

	"github.com/jiayuwangcj/harness-bridge-public/internal/frontend/feishu"
	"github.com/jiayuwangcj/harness-bridge-public/internal/privatefile"
	p "github.com/jiayuwangcj/harness-bridge-public/pkg/protocol"
)

func main() {
	config := flag.String("config", "", "private configuration for the exact conversation")
	task := flag.String("task", "", "authorized parent task ID")
	attempt := flag.String("attempt", "", "authorized parent attempt ID")
	statusOnly := flag.Bool("status", false, "read the original send receipt")
	flag.Parse()
	raw, err := privatefile.Read(*config)
	if err != nil {
		fmt.Fprintln(os.Stderr, "cannot read private configuration")
		os.Exit(1)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 40*time.Second)
	defer cancel()
	status, err := feishu.PasswordDemo(ctx, raw, *task, *attempt, *statusOnly)
	if err != nil {
		for _, known := range []error{p.ErrForbidden, p.ErrNotFound, p.ErrConflict, p.ErrInvalid} {
			if errors.Is(err, known) {
				fmt.Fprintln(os.Stderr, known)
				os.Exit(1)
			}
		}
		fmt.Fprintln(os.Stderr, "password card operation unavailable")
		os.Exit(1)
	}
	if json.NewEncoder(os.Stdout).Encode(status) != nil {
		os.Exit(1)
	}
}
