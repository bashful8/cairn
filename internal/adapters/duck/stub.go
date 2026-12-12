//go:build noduckdb

package duck

import (
	"context"
	"errors"

	"github.com/bashful8/cairn/internal/domain"
)

// Available reports whether this build embeds DuckDB.
const Available = false

var errUnavailable = errors.New("built without DuckDB (noduckdb tag)")

// Codec is unavailable in this build.
type Codec struct{}

// Write fails.
func (Codec) Write(context.Context, string, []*domain.Event) error { return errUnavailable }

// Read fails.
func (Codec) Read(context.Context, string) ([]*domain.Event, error) { return nil, errUnavailable }

// Checkpoint fails.
func (Codec) Checkpoint(context.Context, string, []byte) error { return errUnavailable }

// Query fails.
func Query(context.Context, Source, string, int) (Result, error) { return Result{}, errUnavailable }
