package natsbus

import (
	"context"
	"errors"
	"fmt"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
)

// DeadLetters reads and rewrites parked messages, for data subject requests.
type DeadLetters struct {
	JS     jetstream.JetStream
	Config Config
}

// Rewrite calls fn on every parked message of an organization. When fn reports a change, the message is
// replaced by the returned data (dropped if nil) and the original is overwritten on disk.
func (d DeadLetters) Rewrite(ctx context.Context, org string, fn func(data []byte) ([]byte, bool, error)) error {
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
	// Replacements land after LastSeq, so they are not visited again.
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
		data, changed, err := fn(msg.Data)
		if err != nil {
			return err
		}
		if !changed {
			continue
		}
		if data != nil {
			if _, err := d.JS.PublishMsg(ctx, &nats.Msg{Subject: msg.Subject, Header: msg.Header, Data: data}); err != nil {
				return fmt.Errorf("dead letters: %w", err)
			}
		}
		if err := stream.SecureDeleteMsg(ctx, seq); err != nil {
			return fmt.Errorf("dead letters: %w", err)
		}
	}
	return nil
}
