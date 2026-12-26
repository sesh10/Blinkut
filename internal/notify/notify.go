// Package notify sends order notifications at least once, deduplicated by event ID.
package notify

import (
	"context"
	"net/http"
	"time"

	"blinkut/internal/events"
	"blinkut/internal/platform"
)

func New(ctx context.Context, cfg platform.Config) (http.Handler, error) {
	rdb, err := platform.Redis(cfg.RedisURL)
	if err != nil {
		return nil, err
	}
	go events.Consume(ctx, rdb, events.Orders, "notify", func(ctx context.Context, e events.Event) error {
		if e.Type != "order.confirmed" && e.Type != "order.cancelled" && e.Type != "order.refunded" {
			return nil
		}
		key := "notified:" + e.ID
		n, err := rdb.Exists(ctx, key).Result()
		if err != nil || n == 1 {
			return err
		}
		platform.Log(ctx).Info("notification sent", "type", e.Type, "order_id", e.Key)
		return rdb.Set(ctx, key, 1, 24*time.Hour).Err()
	})
	return platform.Wrap("notifier", http.NewServeMux()), nil
}
