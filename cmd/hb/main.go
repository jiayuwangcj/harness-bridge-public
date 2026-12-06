package main

import (
	"context"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/jiayuwangcj/harness-bridge-public/internal/app"
	"github.com/jiayuwangcj/harness-bridge-public/internal/frontend/feishu"
)

func main() {
	path := flag.String("config", "", "absolute path to private JSON configuration")
	identity := flag.Bool("internal-feishu-identity", false, "private SDK identity verification helper")
	flag.Parse()
	if *identity {
		output := os.Stdout
		null, err := os.OpenFile(os.DevNull, os.O_WRONLY, 0)
		if err != nil {
			os.Exit(1)
		}
		os.Stdout = null
		ctx, cancel := context.WithTimeout(context.Background(), 12*time.Second)
		defer cancel()
		if feishu.CheckChannelIdentity(ctx, os.Stdin, output) != nil {
			os.Exit(1)
		}
		return
	}
	if *path == "" {
		fmt.Fprintln(os.Stderr, "usage: hb -config /absolute/private/config.json")
		os.Exit(2)
	}
	c, err := app.Load(*path)
	if err != nil {
		fmt.Fprintln(os.Stderr, "hb: invalid or inaccessible private configuration")
		os.Exit(1)
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := app.New().Run(ctx, c); err != nil {
		fmt.Fprintln(os.Stderr, "hb: runtime stopped with an error; verify configured storage, modules and endpoints")
		os.Exit(1)
	}
}
