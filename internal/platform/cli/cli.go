// Package cli parses the cairn command line.
package cli

import (
	"errors"
	"flag"
	"fmt"
	"io"
	"slices"
	"time"
)

// Command is the parsed command line.
type Command struct {
	Name     string        // "serve" | "migrate" | "version" | "export" | "restore" | "status" | "delta-sync" | "query" | "import" | "subject" | "mcp" | "bench" | "push" | "pull" | "dlq"
	Mode     string        // serve only: "api" | "worker" | "admin" | "all" (default "all")
	Org      string        // query, import, subject, mcp, push, pull (default "default")
	App      string        // import
	Env      string        // import (default "prod")
	Action   string        // subject: "export" | "purge"; dlq: "list" | "replay" | "discard"
	Seq      uint64        // dlq discard: one message (default: all of the organization's)
	Yes      bool          // dlq discard: do it; without it, only list what would go
	Arg      string        // query: SQL; import, push: file; subject: id; bench: event code
	URL      string        // bench
	Rate     int           // bench: events per second
	Batch    int           // bench: events per request
	Duration time.Duration // bench
}

var modes = []string{"api", "worker", "admin", "all"}

// Parse parses os.Args[1:]. Unknown command, unknown flag or invalid mode → error. No args → error with usage.
func Parse(args []string) (Command, error) {
	if len(args) == 0 {
		return Command{}, errors.New("no command given\n\n" + Usage())
	}
	cmd := Command{Name: args[0]}
	rest := args[1:]
	fs := flag.NewFlagSet(cmd.Name, flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	org := func() { fs.StringVar(&cmd.Org, "org", "default", "") }
	positional := 0

	switch cmd.Name {
	case "serve":
		fs.StringVar(&cmd.Mode, "mode", "all", "")
	case "migrate", "version", "export", "restore", "status":
	case "query":
		org()
		positional = 1
	case "delta-sync":
		fs.StringVar(&cmd.Org, "org", "", "") // empty: every organization
	case "mcp", "pull":
		org()
	case "push":
		org()
		positional = 1
	case "import":
		org()
		fs.StringVar(&cmd.App, "app", "", "")
		fs.StringVar(&cmd.Env, "env", "prod", "")
		positional = 1
	case "subject":
		if len(rest) == 0 || (rest[0] != "export" && rest[0] != "purge") {
			return Command{}, errors.New("subject: want export or purge")
		}
		cmd.Action, rest = rest[0], rest[1:]
		org()
		positional = 1
	case "dlq":
		if len(rest) == 0 || !slices.Contains([]string{"list", "replay", "discard"}, rest[0]) {
			return Command{}, errors.New("dlq: want list, replay or discard")
		}
		cmd.Action, rest = rest[0], rest[1:]
		org()
		if cmd.Action == "discard" {
			fs.Uint64Var(&cmd.Seq, "seq", 0, "")
			fs.BoolVar(&cmd.Yes, "yes", false, "")
		}
	case "bench":
		fs.StringVar(&cmd.URL, "url", "http://localhost:8080", "")
		fs.IntVar(&cmd.Rate, "rate", 1000, "")
		fs.IntVar(&cmd.Batch, "batch", 10, "")
		fs.DurationVar(&cmd.Duration, "duration", 30*time.Second, "")
		positional = 1
	default:
		return Command{}, fmt.Errorf("unknown command %q", cmd.Name)
	}

	if err := fs.Parse(rest); err != nil {
		return Command{}, fmt.Errorf("%s: %w", cmd.Name, err)
	}
	if fs.NArg() > positional {
		return Command{}, fmt.Errorf("%s: unexpected argument %q", cmd.Name, fs.Arg(positional))
	}
	if fs.NArg() < positional {
		return Command{}, fmt.Errorf("%s: missing argument (flags go before it)", cmd.Name)
	}
	cmd.Arg = fs.Arg(0)
	switch {
	case cmd.Name == "serve" && !slices.Contains(modes, cmd.Mode):
		return Command{}, fmt.Errorf("serve: invalid mode %q (want api, worker, admin or all)", cmd.Mode)
	case cmd.Name == "import" && cmd.App == "":
		return Command{}, errors.New("import: --app is required")
	case cmd.Name == "bench" && (cmd.Rate <= 0 || cmd.Duration <= 0 || cmd.Batch < 1 || cmd.Batch > 500):
		return Command{}, errors.New("bench: --rate and --duration must be positive, --batch 1..500")
	}
	return cmd, nil
}

// Usage returns the help text (lists commands and modes).
func Usage() string {
	return `Usage: cairn <command> [flags] [argument]

Commands:
  serve [--mode=api|worker|admin|all]     run the service (default mode: all)
  migrate                                 apply pending database migrations
  version                                 print version and commit
  export                                  archive complete days and prune the hot window now
  restore                                 rebuild an empty, migrated database from the archive
  delta-sync [--org=o]                    bring the archive's Delta tables up to date (all orgs by default)
  status                                  print operational state
  query [--org=o] "SELECT … FROM all_events"
  import --app=a [--org=o --env=e] file.ndjson
  subject export|purge [--org=o] <id>     data subject requests (LGPD)
  dlq list|replay [--org=o]               inspect dead letters; replay them once the cause is fixed
  dlq discard [--org=o --seq=n --yes]     drop dead letters for good (lists them unless --yes)
  mcp [--org=o]                           MCP server on stdio
  pull [--org=o]                          print the catalog as events.yaml
  push [--org=o] events.yaml              make the catalog match the file
  bench [--url= --rate= --duration= --batch=] <event-code>   load test; ingest key in CAIRN_BENCH_KEY
`
}
