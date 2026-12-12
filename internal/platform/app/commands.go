package app

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"os"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"

	"github.com/bashful8/cairn/internal/adapters/natsbus"
	"github.com/bashful8/cairn/internal/catalog"
	"github.com/bashful8/cairn/internal/domain"
	"github.com/bashful8/cairn/internal/mcpserver"
	"github.com/bashful8/cairn/internal/platform/cli"
	"github.com/bashful8/cairn/internal/platform/config"
)

// Run executes the one-shot commands.
func Run(ctx context.Context, cfg config.Config, cmd cli.Command, stdout io.Writer, log *slog.Logger) error {
	pool, err := openPostgres(ctx, cfg.PostgresURL)
	if err != nil {
		return err
	}
	defer pool.Close()
	a, err := newArchive(cfg, pool)
	if err != nil {
		return err
	}
	defer closeArchive(a, log)
	out := json.NewEncoder(stdout)

	switch cmd.Name {
	case "export":
		return Maintain(ctx, a, cfg, log)
	case "delta-sync":
		n, err := a.SyncDelta(ctx, cmd.Org)
		if err == nil {
			log.Info("delta sync", "tables_changed", n)
		}
		return err
	case "restore":
		if a.Store == nil {
			return errors.New("ARCHIVE_TARGET is not set")
		}
		n, err := a.Restore(ctx)
		if err == nil {
			log.Info("restore", "events", n)
		}
		return err
	case "query":
		// The CLI has direct database access, so it is an operator: no masking.
		res, err := a.Query(ctx, cmd.Org, cmd.Arg, false)
		if err != nil {
			return err
		}
		return out.Encode(res)
	case "import":
		if a.Store == nil {
			return errors.New("ARCHIVE_TARGET is not set")
		}
		f, err := os.Open(cmd.Arg)
		if err != nil {
			return err
		}
		defer f.Close()
		n, err := a.Import(ctx, cmd.Org, cmd.App, cmd.Env, f)
		if err != nil {
			return err
		}
		log.Info("import", "new_events", n)
		return nil
	case "subject":
		// Dead letters hold events too, so the broker must be reachable for a complete answer.
		js, closeNATS, err := openJetStream(cfg)
		if err != nil {
			return err
		}
		defer closeNATS()
		a.Dead = natsbus.DeadLetters{JS: js, Config: natsbus.Defaults(cfg.StreamMaxBytes)}
		if cmd.Action == "export" {
			_, err := a.SubjectExport(ctx, cmd.Org, cmd.Arg, stdout)
			return err
		}
		n, err := a.SubjectPurge(ctx, cmd.Org, cmd.Arg)
		if err == nil {
			log.Info("subject purged", "events", n)
		}
		return err
	case "dlq":
		js, closeNATS, err := openJetStream(cfg)
		if err != nil {
			return err
		}
		defer closeNATS()
		dead := natsbus.DeadLetters{JS: js, Config: natsbus.Defaults(cfg.StreamMaxBytes)}
		if cmd.Action == "replay" {
			n, err := dead.Replay(ctx, cmd.Org)
			log.Info("replayed", "messages", n)
			return err
		}
		if cmd.Action == "discard" {
			// Dead letters are events that were acknowledged, so this is the one place they are lost on
			// purpose: each one is logged (without its payload) before it goes.
			dropped, err := dead.Discard(ctx, cmd.Org, cmd.Seq, cmd.Yes)
			for _, p := range dropped {
				d := describe(p)
				if cmd.Yes {
					log.Warn("dead letter discarded", "org", cmd.Org, "seq", d.Seq, "reason", d.Reason, "events", d.Events)
				}
				if encErr := out.Encode(d); encErr != nil && err == nil {
					err = encErr
				}
			}
			if !cmd.Yes && err == nil {
				log.Info("nothing discarded: these would be; repeat with --yes", "messages", len(dropped))
			}
			return err
		}
		parked, err := dead.List(ctx, cmd.Org)
		if err != nil {
			return err
		}
		for _, p := range parked {
			if err := out.Encode(describe(p)); err != nil {
				return err
			}
		}
		return nil
	case "status":
		js, closeNATS, err := openJetStream(cfg)
		if err != nil {
			return err
		}
		defer closeNATS()
		s, err := status(ctx, pool, js, a)
		if err != nil {
			return err
		}
		return out.Encode(s)
	case "pull", "push":
		store := &catalog.Store{Pool: pool}
		org, err := store.Org(ctx, cmd.Org)
		if err != nil {
			return fmt.Errorf("organization %q: %w", cmd.Org, err)
		}
		if cmd.Name == "pull" {
			data, err := store.Pull(ctx, org)
			if err != nil {
				return err
			}
			_, err = stdout.Write(data)
			return err
		}
		data, err := os.ReadFile(cmd.Arg)
		if err != nil {
			return err
		}
		changes, err := store.Push(ctx, "cli", org, data)
		for _, c := range changes {
			fmt.Fprintln(stdout, c)
		}
		return err
	case "mcp":
		org, err := (&catalog.Store{Pool: pool}).Org(ctx, cmd.Org)
		if err != nil {
			return fmt.Errorf("organization %q: %w", cmd.Org, err)
		}
		return mcpserver.Run(ctx, &catalog.Store{Pool: pool}, a, org)
	}
	return fmt.Errorf("unhandled command %q", cmd.Name)
}

func openJetStream(cfg config.Config) (jetstream.JetStream, func(), error) {
	nc, err := nats.Connect(cfg.NATSURL, nats.Timeout(connectTimeout))
	if err != nil {
		return nil, nil, fmt.Errorf("nats: %w", err)
	}
	js, err := jetstream.New(nc)
	if err != nil {
		nc.Close()
		return nil, nil, err
	}
	return js, nc.Close, nil
}

// deadLetter is one line of `cairn dlq list`. Payloads and actors are left out: they may be personal data.
type deadLetter struct {
	Seq      uint64    `json:"seq"`
	ParkedAt time.Time `json:"parked_at"`
	Reason   string    `json:"reason"`
	Events   []string  `json:"events"` // "<code> <event_id>"; empty when the message cannot be decoded
}

func describe(p natsbus.Parked) deadLetter {
	d := deadLetter{Seq: p.Seq, ParkedAt: p.ParkedAt.UTC(), Reason: p.Reason, Events: []string{}}
	var events []*domain.Event
	if json.Unmarshal(p.Data, &events) == nil {
		for _, e := range events {
			if e != nil {
				d.Events = append(d.Events, e.Code+" "+e.EventID.String())
			}
		}
	}
	return d
}

// BenchResult is what `cairn bench` measured.
type BenchResult struct {
	Sent      int           `json:"sent"`
	Accepted  int           `json:"accepted"`
	Failed    int           `json:"failed_requests"`
	PerSecond float64       `json:"accepted_per_second"`
	P50       time.Duration `json:"p50_ns"`
	P99       time.Duration `json:"p99_ns"`
}

// Bench sends batches of events at the requested rate and measures request latency.
func Bench(ctx context.Context, url, key, code string, rate, batch int, d time.Duration, payload string) (BenchResult, error) {
	const workers = 256
	if key == "" {
		return BenchResult{}, errors.New("CAIRN_BENCH_KEY is not set")
	}
	if payload == "" {
		payload = "{}"
	}
	item, err := json.Marshal(map[string]any{"code": code, "payload": json.RawMessage(payload)})
	if err != nil {
		return BenchResult{}, err
	}
	body := "[" + strings.TrimSuffix(strings.Repeat(string(item)+",", batch), ",") + "]"
	client := &http.Client{Timeout: 10 * time.Second, Transport: &http.Transport{MaxIdleConnsPerHost: workers}}

	ctx, cancel := context.WithTimeout(ctx, d)
	defer cancel()
	var mu sync.Mutex
	var res BenchResult
	var latencies []time.Duration
	jobs := make(chan time.Time, workers) // when each request was due
	var wg sync.WaitGroup
	for range workers {
		wg.Go(func() {
			for due := range jobs {
				req, err := http.NewRequest(http.MethodPost, url+"/v1/events", strings.NewReader(body))
				if err != nil {
					continue
				}
				req.Header.Set("Authorization", "Bearer "+key)
				resp, err := client.Do(req)
				var ack struct{ Accepted int }
				ok := false
				if err == nil {
					ok = resp.StatusCode == http.StatusAccepted && json.NewDecoder(resp.Body).Decode(&ack) == nil
					_, _ = io.Copy(io.Discard, resp.Body)
					resp.Body.Close()
				}
				// From when it was due, so a server that stalls the senders cannot hide the wait.
				took := time.Since(due)
				mu.Lock()
				res.Sent += batch
				if ok {
					res.Accepted += ack.Accepted
					latencies = append(latencies, took)
				} else {
					res.Failed++
				}
				mu.Unlock()
			}
		})
	}
	begin := time.Now()
	every := time.Duration(float64(time.Second) * float64(batch) / float64(rate))
	// Timers are coarser than the interval at high rates, so each wake-up sends everything now due.
	tick := time.NewTicker(time.Millisecond)
	defer tick.Stop()
	due := begin
loop:
	for {
		select {
		case <-ctx.Done():
			break loop
		case <-tick.C:
		}
		for ; !due.After(time.Now()); due = due.Add(every) {
			select {
			case jobs <- due:
			case <-ctx.Done():
				break loop
			}
		}
	}
	close(jobs)
	wg.Wait()
	res.PerSecond = float64(res.Accepted) / time.Since(begin).Seconds()
	if n := len(latencies); n > 0 {
		slices.Sort(latencies)
		res.P50, res.P99 = latencies[n/2], latencies[n*99/100]
	}
	return res, nil
}
