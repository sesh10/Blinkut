// Package catalog is the CQRS read side. It only reads Redis, so it stays up when inventory is slow or down.
package catalog

import (
	"context"
	"encoding/json"
	"net/http"
	"sync"
	"time"

	"blinkut/internal/events"
	"blinkut/internal/inventory"
	"blinkut/internal/platform"

	"github.com/redis/go-redis/v9"
)

type Product struct {
	ProductID string `json:"product_id"`
	Available int    `json:"available"`
	Version   int64  `json:"version"`
}

// apply only moves forward in version, so duplicates, retries and replays are harmless.
var apply = redis.NewScript(`
local v = tonumber(redis.call('HGET', KEYS[2], ARGV[1]) or '0')
if tonumber(ARGV[2]) > v then
  redis.call('HSET', KEYS[2], ARGV[1], ARGV[2])
  redis.call('HSET', KEYS[1], ARGV[1], ARGV[3])
end
return 1`)

func keys(store string) []string {
	return []string{"rm:{" + store + "}:products", "rm:{" + store + "}:versions"}
}

func Project(rdb *redis.Client) events.Handler {
	return func(ctx context.Context, e events.Event) error {
		var s inventory.StockChanged
		if err := json.Unmarshal(e.Data, &s); err != nil {
			return err
		}
		b, _ := json.Marshal(Product{s.ProductID, s.Available, s.Version})
		return apply.Run(ctx, rdb, keys(s.StoreID), s.ProductID, s.Version, b).Err()
	}
}

// Replay rebuilds the read model from the event stream.
func Replay(ctx context.Context, rdb *redis.Client) (int, error) {
	n, start, h := 0, "-", Project(rdb)
	it := rdb.Scan(ctx, 0, "rm:*", 1000).Iterator()
	for it.Next(ctx) {
		if err := rdb.Del(ctx, it.Val()).Err(); err != nil {
			return 0, err
		}
	}
	if err := it.Err(); err != nil {
		return 0, err
	}
	for {
		msgs, err := rdb.XRangeN(ctx, events.Inventory, start, "+", 1000).Result()
		if err != nil || len(msgs) == 0 {
			return n, err
		}
		for _, m := range msgs {
			e, err := events.Parse(m)
			if err == nil {
				err = h(ctx, e)
			}
			if err != nil {
				return n, err
			}
			n++
			start = "(" + m.ID
		}
	}
}

type entry struct {
	at   time.Time
	list []json.RawMessage
}

func New(ctx context.Context, cfg platform.Config) (http.Handler, error) {
	rdb, err := platform.Redis(cfg.RedisURL)
	if err != nil {
		return nil, err
	}
	go events.Consume(ctx, rdb, events.Inventory, "catalog", Project(rdb))
	var cache sync.Map // store -> entry; short TTL absorbs spikes and serves stale if Redis fails
	mux := http.NewServeMux()
	mux.HandleFunc("GET /api/stores/{storeId}/products", func(w http.ResponseWriter, r *http.Request) {
		store := r.PathValue("storeId")
		c, ok := cache.Load(store)
		if !ok || time.Since(c.(entry).at) > 500*time.Millisecond {
			vals, err := rdb.HVals(r.Context(), keys(store)[0]).Result()
			if err != nil && !ok {
				platform.Fail(w, 503, "catalog unavailable")
				return
			}
			if err == nil {
				e := entry{time.Now(), []json.RawMessage{}}
				for _, v := range vals {
					e.list = append(e.list, json.RawMessage(v))
				}
				c = e
				if len(vals) > 0 { // do not let unknown store IDs grow the cache
					cache.Store(store, e)
				}
			}
		}
		platform.JSON(w, 200, map[string]any{"store_id": store, "products": c.(entry).list})
	})
	return platform.Wrap("catalog", mux), nil
}
