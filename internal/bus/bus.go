package bus

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"time"

	"github.com/nats-io/nats.go/jetstream"
)

const (
	Stream     = "POSITIONS"
	DeadStream = "POSITIONS_DLQ"
	Subjects   = "positions.>"
	DeadSubj   = "dlq.positions"
	Producers  = "PRODUCERS"
	DedupWin   = 30 * time.Second
)

type Config struct {
	MaxAge   time.Duration
	MaxBytes int64
	Replicas int
}

func Defaults() Config {
	return Config{MaxAge: time.Hour, MaxBytes: 2 << 30, Replicas: 1}
}

func Subject(producer string) string { return "positions." + producer }

func Setup(ctx context.Context, js jetstream.JetStream, c Config) error {
	_, err := js.CreateOrUpdateStream(ctx, jetstream.StreamConfig{
		Name:       Stream,
		Subjects:   []string{Subjects},
		Retention:  jetstream.InterestPolicy,
		Storage:    jetstream.FileStorage,
		Discard:    jetstream.DiscardOld,
		MaxAge:     c.MaxAge,
		MaxBytes:   c.MaxBytes,
		Duplicates: DedupWin,
		Replicas:   c.Replicas,
	})
	if err != nil {
		return fmt.Errorf("stream %s: %w", Stream, err)
	}
	_, err = js.CreateOrUpdateStream(ctx, jetstream.StreamConfig{
		Name:      DeadStream,
		Subjects:  []string{DeadSubj},
		Retention: jetstream.LimitsPolicy,
		Storage:   jetstream.FileStorage,
		MaxAge:    7 * 24 * time.Hour,
		MaxMsgs:   1_000_000,
		Replicas:  c.Replicas,
	})
	if err != nil {
		return fmt.Errorf("stream %s: %w", DeadStream, err)
	}
	_, err = js.CreateOrUpdateKeyValue(ctx, jetstream.KeyValueConfig{
		Bucket:   Producers,
		History:  1,
		Storage:  jetstream.FileStorage,
		Replicas: c.Replicas,
	})
	if err != nil {
		return fmt.Errorf("bucket %s: %w", Producers, err)
	}
	return nil
}

func Epoch(ctx context.Context, js jetstream.JetStream, producer string) (uint64, error) {
	kv, err := js.KeyValue(ctx, Producers)
	if err != nil {
		return 0, err
	}
	for ctx.Err() == nil {
		e, err := kv.Get(ctx, producer)
		if errors.Is(err, jetstream.ErrKeyNotFound) {
			if _, err := kv.Create(ctx, producer, []byte("1")); err == nil {
				return 1, nil
			}
			continue
		}
		if err != nil {
			return 0, err
		}
		prev, err := strconv.ParseUint(string(e.Value()), 10, 64)
		if err != nil {
			return 0, fmt.Errorf("producer %s: stored epoch %q: %w", producer, e.Value(), err)
		}
		next := prev + 1
		if _, err := kv.Update(ctx, producer, []byte(strconv.FormatUint(next, 10)), e.Revision()); err == nil {
			return next, nil
		}
	}
	return 0, fmt.Errorf("producer %s: claim epoch: %w", producer, ctx.Err())
}
