package app

import (
	"context"
	"log/slog"
	"sync"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

const (
	flushRejectionsEvery = 5 * time.Second
	keepRejectionsDays   = 30
)

// The key holds nothing a client chooses, so the table stays small however badly a client behaves.
type rejection struct{ org, app, reason string }

// rejections tallies refused events in memory and adds them to the database now and then:
// a rejected request must not cost a database write.
type rejections struct {
	mu     sync.Mutex
	counts map[rejection]int64
}

func (r *rejections) add(org, app, reason string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.counts == nil {
		r.counts = map[rejection]int64{}
	}
	r.counts[rejection{org, app, reason}]++
}

func (r *rejections) flush(ctx context.Context, pool *pgxpool.Pool) error {
	r.mu.Lock()
	counts := r.counts
	r.counts = nil
	r.mu.Unlock()
	if len(counts) == 0 {
		return nil
	}
	err := pgx.BeginFunc(ctx, pool, func(tx pgx.Tx) error {
		for k, n := range counts {
			if _, err := tx.Exec(ctx, `INSERT INTO ops.rejections AS t (day, org, app, reason, events)
				VALUES ((now() AT TIME ZONE 'UTC')::date, $1, $2, $3, $4)
				ON CONFLICT (day, org, app, reason) DO UPDATE SET events = t.events + $4`,
				k.org, k.app, k.reason, n); err != nil {
				return err
			}
		}
		_, err := tx.Exec(ctx, "DELETE FROM ops.rejections WHERE day < (now() AT TIME ZONE 'UTC')::date - $1::int",
			keepRejectionsDays)
		return err
	})
	if err != nil { // keep them for the next attempt
		r.mu.Lock()
		defer r.mu.Unlock()
		if r.counts == nil {
			r.counts = map[rejection]int64{}
		}
		for k, n := range counts {
			r.counts[k] += n
		}
	}
	return err
}

// run flushes until ctx ends, then once more.
func (r *rejections) run(ctx context.Context, pool *pgxpool.Pool, log *slog.Logger) {
	tick := time.NewTicker(flushRejectionsEvery)
	defer tick.Stop()
	for done := false; !done; {
		select {
		case <-ctx.Done():
			done = true
		case <-tick.C:
		}
		fctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), flushRejectionsEvery)
		if err := r.flush(fctx, pool); err != nil {
			log.Warn("rejection counts not saved", "error", err)
		}
		cancel()
	}
}
