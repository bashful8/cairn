// Command cairn is the single cairn binary.
package main

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"os"
	"os/signal"
	"syscall"

	"github.com/leandrolor/cairn/internal/platform/app"
	"github.com/leandrolor/cairn/internal/platform/cli"
	"github.com/leandrolor/cairn/internal/platform/config"
)

// Set with -ldflags "-X main.version=... -X main.commit=...".
var (
	version = "dev"
	commit  = "none"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	// After the first signal, restore default handling so a second one kills the process.
	context.AfterFunc(ctx, stop)
	os.Exit(run(ctx, os.Args[1:], os.Getenv, os.Stdout, os.Stderr))
}

func run(ctx context.Context, args []string, getenv func(string) string, stdout, stderr io.Writer) int {
	cmd, err := cli.Parse(args)
	if err != nil {
		fmt.Fprintln(stderr, "cairn:", err)
		return 2
	}
	if cmd.Name == "version" {
		fmt.Fprintf(stdout, "cairn %s (%s)\n", version, commit)
		return 0
	}

	if cmd.Name == "bench" {
		res, err := app.Bench(ctx, cmd.URL, getenv("CAIRN_BENCH_KEY"), cmd.Arg, cmd.Rate, cmd.Batch, cmd.Duration, getenv("CAIRN_BENCH_PAYLOAD"))
		if err != nil {
			fmt.Fprintln(stderr, "cairn:", err)
			return 1
		}
		fmt.Fprintf(stdout, "sent=%d accepted=%d failed_requests=%d accepted/s=%.0f p50=%s p99=%s\n",
			res.Sent, res.Accepted, res.Failed, res.PerSecond, res.P50, res.P99)
		return 0
	}

	cfg, err := config.Load(getenv)
	if err != nil {
		fmt.Fprintf(stderr, "cairn: invalid configuration:\n%v\n", err)
		return 1
	}
	var level slog.Level
	if err := level.UnmarshalText([]byte(cfg.LogLevel)); err != nil {
		fmt.Fprintln(stderr, "cairn:", err)
		return 1
	}
	log := slog.New(slog.NewJSONHandler(stderr, &slog.HandlerOptions{Level: level}))

	switch cmd.Name {
	case "migrate":
		err = app.Migrate(ctx, cfg, log)
	case "serve":
		err = app.Serve(ctx, cfg, cmd.Mode, log)
	default:
		err = app.Run(ctx, cfg, cmd, stdout, log)
	}
	if err != nil {
		log.Error(cmd.Name+" failed", "error", err)
		return 1
	}
	return 0
}
