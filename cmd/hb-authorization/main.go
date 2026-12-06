package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"syscall"
	"time"

	auth "github.com/jiayuwangcj/harness-bridge-public/internal/authorization"
	p "github.com/jiayuwangcj/harness-bridge-public/pkg/protocol"
	"golang.org/x/term"
)

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, errorLabel(err))
		os.Exit(1)
	}
}

func errorLabel(err error) string {
	for _, stable := range []error{p.ErrInvalid, p.ErrForbidden, p.ErrNotFound, p.ErrConflict, p.ErrUnsupported, context.Canceled, context.DeadlineExceeded} {
		if errors.Is(err, stable) {
			return stable.Error()
		}
	}
	return "authorization service unavailable"
}

func run() error {
	config := flag.String("config", "", "private authorization config")
	socket := flag.String("socket", "", "authorized local Unix socket")
	task := flag.String("task", "", "parent task ID")
	attempt := flag.String("attempt", "", "parent attempt ID")
	flag.Parse()
	args := flag.Args()
	if len(args) == 0 {
		return p.ErrInvalid
	}
	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()
	limit := syscall.Rlimit{}
	if err := syscall.Setrlimit(syscall.RLIMIT_CORE, &limit); err != nil {
		return p.ErrUnavailable
	}
	switch args[0] {
	case "serve", "inspect", "approve":
		s, err := auth.Load(ctx, *config)
		if err != nil {
			return err
		}
		defer s.Close()
		switch args[0] {
		case "serve":
			if len(args) != 1 {
				return p.ErrInvalid
			}
			return s.Serve(ctx)
		case "inspect":
			if len(args) != 2 {
				return p.ErrInvalid
			}
			out, action, scope, err := s.Inspect(ctx, args[1])
			if err != nil {
				return err
			}
			return json.NewEncoder(os.Stdout).Encode(struct {
				auth.Receipt
				Description string     `json:"description"`
				Scope       auth.Scope `json:"scope"`
			}{out, action.Description(), scope})
		case "approve":
			if len(args) != 2 {
				return p.ErrInvalid
			}
			return approve(ctx, s, args[1])
		}
	case "request", "status", "cancel", "wait":
		if len(args) != 2 || *task == "" || *attempt == "" {
			return p.ErrInvalid
		}
		client, err := auth.NewClient(*socket)
		if err != nil {
			return err
		}
		ctx, stop := context.WithTimeout(ctx, 7*time.Minute)
		defer stop()
		req := auth.Request{Action: args[0], Task: *task, Attempt: *attempt, ID: args[1]}
		var out auth.Receipt
		switch req.Action {
		case "request":
			req.Action, req.Operation, req.ID = "start", req.ID, ""
			out, err = client.Request(ctx, req)
		case "wait":
			out, err = client.Wait(ctx, req)
		default:
			out, err = client.Request(ctx, req)
		}
		if err != nil {
			return err
		}
		if err := json.NewEncoder(os.Stdout).Encode(out); err != nil {
			return err
		}
		if args[0] == "wait" && out.State != "succeeded" {
			return p.ErrConflict
		}
		return nil
	}
	return p.ErrInvalid
}

func approve(ctx context.Context, service *auth.Service, id string) error {
	out, action, scope, err := service.Inspect(ctx, id)
	if err != nil {
		return err
	}
	if out.State != "waiting" {
		return json.NewEncoder(os.Stdout).Encode(out)
	}
	if out.Remote {
		return p.ErrUnsupported
	}
	tty, err := os.OpenFile("/dev/tty", os.O_RDWR, 0)
	if err != nil {
		return p.ErrForbidden
	}
	defer tty.Close()
	fmt.Fprintf(tty, "节点 %s，工程 %s\n操作 %s · %s\n", scope.Node, scope.Workspace, id, action.Description())
	var password []byte
	if action.Kind == "bitwarden" {
		fmt.Fprint(tty, "Bitwarden 主密码：")
		password, err = term.ReadPassword(int(tty.Fd()))
		fmt.Fprintln(tty)
		defer clear(password)
		if err != nil {
			return p.ErrUnavailable
		}
	}
	out, err = service.Approve(ctx, id, password)
	if err != nil {
		return err
	}
	return json.NewEncoder(os.Stdout).Encode(out)
}
