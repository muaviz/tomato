package tracking

import (
	"context"
	"log/slog"
	"time"

	"github.com/redis/go-redis/v9"
)

type hubCmd struct {
	unsub   bool
	channel string
	subCh   chan []byte
	done    chan error
}

// Hub multiplexes all SSE order subscriptions over a single Redis Pub/Sub connection.
// All map mutations and Redis Subscribe/Unsubscribe calls happen inside the single owner goroutine
// so no mutex is ever held across network calls.
type Hub struct {
	rdb    *redis.Client
	logger *slog.Logger
	cmdCh  chan hubCmd
	doneCh chan struct{}
	cancel context.CancelFunc
}

func NewHub(rdb *redis.Client, logger *slog.Logger) *Hub {
	return &Hub{
		rdb:    rdb,
		logger: logger,
		cmdCh:  make(chan hubCmd, 64),
		doneCh: make(chan struct{}),
	}
}

func (h *Hub) Start(parent context.Context) {
	ctx, cancel := context.WithCancel(parent)
	h.cancel = cancel
	go h.run(ctx)
}

func (h *Hub) Close() {
	if h.cancel != nil {
		h.cancel()
	}
	<-h.doneCh
}

func (h *Hub) Subscribe(ctx context.Context, channel string) (<-chan []byte, func(), error) {
	subCh := make(chan []byte, 32)
	done := make(chan error, 1)
	cmd := hubCmd{channel: channel, subCh: subCh, done: done}

	select {
	case h.cmdCh <- cmd:
	case <-ctx.Done():
		return nil, nil, ctx.Err()
	case <-h.doneCh:
		return nil, nil, context.Canceled
	}

	select {
	case err := <-done:
		if err != nil {
			return nil, nil, err
		}
	case <-ctx.Done():
		// Command may already be queued; send best-effort unsub so the owner goroutine never leaks the Redis subscription.
		select {
		case h.cmdCh <- hubCmd{unsub: true, channel: channel, subCh: subCh}:
		case <-h.doneCh:
		}
		return nil, nil, ctx.Err()
	case <-h.doneCh:
		return nil, nil, context.Canceled
	}

	unsub := func() {
		select {
		case h.cmdCh <- hubCmd{unsub: true, channel: channel, subCh: subCh}:
		case <-h.doneCh:
		}
	}
	return subCh, unsub, nil
}

func (h *Hub) run(ctx context.Context) {
	defer close(h.doneCh)
	subs := make(map[string]map[chan []byte]struct{})
	backoff := 1 * time.Second

	for {
		if ctx.Err() != nil {
			return
		}
		pubsub := h.rdb.Subscribe(ctx)
		if len(subs) > 0 {
			channels := make([]string, 0, len(subs))
			for ch := range subs {
				channels = append(channels, ch)
			}
			if err := pubsub.Subscribe(ctx, channels...); err != nil {
				h.logger.Error("pubsub_resubscribe_error", "error", err)
				_ = pubsub.Close()
				if !sleepOrDone(ctx, backoff) {
					return
				}
				backoff = min(backoff*2, 5*time.Second)
				continue
			}
		}
		backoff = 1 * time.Second
		msgCh := pubsub.Channel()

	inner:
		for {
			select {
			case <-ctx.Done():
				_ = pubsub.Close()
				for _, set := range subs {
					for c := range set {
						close(c)
					}
				}
				return

			case cmd := <-h.cmdCh:
				if cmd.unsub {
					set, ok := subs[cmd.channel]
					if !ok {
						continue
					}
					if _, exists := set[cmd.subCh]; exists {
						delete(set, cmd.subCh)
						close(cmd.subCh)
					}
					if len(set) == 0 {
						delete(subs, cmd.channel)
						_ = pubsub.Unsubscribe(ctx, cmd.channel)
					}
					continue
				}

				set, ok := subs[cmd.channel]
				if !ok {
					if err := pubsub.Subscribe(ctx, cmd.channel); err != nil {
						cmd.done <- err
						continue
					}
					set = make(map[chan []byte]struct{})
					subs[cmd.channel] = set
				}
				set[cmd.subCh] = struct{}{}
				cmd.done <- nil

			case msg, ok := <-msgCh:
				if !ok {
					_ = pubsub.Close()
					if !sleepOrDone(ctx, backoff) {
						return
					}
					backoff = min(backoff*2, 5*time.Second)
					break inner
				}
				payload := []byte(msg.Payload)
				for c := range subs[msg.Channel] {
					select {
					case c <- payload:
					default:
						// Drop for slow client so one stuck consumer never blocks others.
					}
				}
			}
		}
	}
}

func sleepOrDone(ctx context.Context, d time.Duration) bool {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-t.C:
		return true
	}
}
