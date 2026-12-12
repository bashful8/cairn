package natsbus

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
)

// DeadLetters reads parked messages: for data subject requests, and for operators to inspect and replay.
type DeadLetters struct {
	JS     jetstream.JetStream
	Config Config
}

// walk visits the messages parked for an organization when it starts; ones parked meanwhile are left.
func (d DeadLetters) walk(ctx context.Context, org string, fn func(jetstream.Stream, *jetstream.RawStreamMsg) error) error {
	stream, err := d.JS.Stream(ctx, d.Config.DLQ)
	if errors.Is(err, jetstream.ErrStreamNotFound) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("dead letters: %w", err)
	}
	info, err := stream.Info(ctx)
	if err != nil {
		return fmt.Errorf("dead letters: %w", err)
	}
	filter := d.Config.DLQSubject + "." + d.Config.Subject + "." + org + ".>"
	for seq := max(info.State.FirstSeq, 1); seq <= info.State.LastSeq; seq++ {
		msg, err := stream.GetMsg(ctx, seq, jetstream.WithGetMsgSubject(filter))
		if errors.Is(err, jetstream.ErrMsgNotFound) {
			return nil
		}
		if err != nil {
			return fmt.Errorf("dead letters: %w", err)
		}
		seq = msg.Sequence
		if seq > info.State.LastSeq {
			return nil
		}
		if err := fn(stream, msg); err != nil {
			return err
		}
	}
	return nil
}

func remove(ctx context.Context, stream jetstream.Stream, seq uint64) error {
	if err := stream.SecureDeleteMsg(ctx, seq); err != nil {
		return fmt.Errorf("dead letters: %w", err)
	}
	return nil
}

// Rewrite calls fn on every parked message of an organization. When fn reports a change, the message is
// replaced by the returned data (dropped if nil) and the original is overwritten on disk.
func (d DeadLetters) Rewrite(ctx context.Context, org string, fn func(data []byte) ([]byte, bool, error)) error {
	return d.walk(ctx, org, func(stream jetstream.Stream, msg *jetstream.RawStreamMsg) error {
		data, changed, err := fn(msg.Data)
		if err != nil || !changed {
			return err
		}
		if data != nil {
			if _, err := d.JS.PublishMsg(ctx, &nats.Msg{Subject: msg.Subject, Header: msg.Header, Data: data}); err != nil {
				return fmt.Errorf("dead letters: %w", err)
			}
		}
		return remove(ctx, stream, msg.Sequence)
	})
}

// Parked describes one dead-lettered message.
type Parked struct {
	Seq      uint64
	ParkedAt time.Time
	Reason   string
	Data     []byte
}

// List returns the messages parked for an organization.
func (d DeadLetters) List(ctx context.Context, org string) ([]Parked, error) {
	var out []Parked
	err := d.walk(ctx, org, func(_ jetstream.Stream, m *jetstream.RawStreamMsg) error {
		out = append(out, Parked{m.Sequence, m.Time, m.Header.Get("Cairn-Reason"), m.Data})
		return nil
	})
	return out, err
}

// Replay hands the parked messages of an organization back to the worker, for use once the cause is fixed.
// Each leaves the dead letters only after the stream has it; one that still fails is parked again.
func (d DeadLetters) Replay(ctx context.Context, org string) (n int, err error) {
	err = d.walk(ctx, org, func(stream jetstream.Stream, m *jetstream.RawStreamMsg) error {
		// No message id: the stream would drop it as a duplicate of the original. Postgres deduplicates.
		if _, err := d.JS.Publish(ctx, strings.TrimPrefix(m.Subject, d.Config.DLQSubject+"."), m.Data); err != nil {
			return fmt.Errorf("replay: %w", err)
		}
		n++
		return remove(ctx, stream, m.Sequence)
	})
	return n, err
}

// Discard drops the parked messages of an organization, or only the one with sequence seq (0: all), and
// overwrites them on disk. They are acknowledged events: with apply false it only returns what it would drop.
func (d DeadLetters) Discard(ctx context.Context, org string, seq uint64, apply bool) ([]Parked, error) {
	var out []Parked
	err := d.walk(ctx, org, func(stream jetstream.Stream, m *jetstream.RawStreamMsg) error {
		if seq != 0 && m.Sequence != seq {
			return nil
		}
		out = append(out, Parked{m.Sequence, m.Time, m.Header.Get("Cairn-Reason"), m.Data})
		if !apply {
			return nil
		}
		return remove(ctx, stream, m.Sequence)
	})
	if err == nil && seq != 0 && len(out) == 0 {
		err = fmt.Errorf("dead letters: no message %d parked for %q", seq, org)
	}
	return out, err
}
