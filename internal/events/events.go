// Package events implements the transactional outbox and at-least-once Redis Streams consumers.
package events

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"log/slog"
	"strings"
	"time"

	"blinkut/internal/platform"

	"github.com/lib/pq"

	"github.com/redis/go-redis/v9"
)

const (
	Inventory = "inventory.events"
	Orders    = "order.events"
	DLQ       = "events.dlq"
)

type Event struct {
	ID            string          `json:"event_id"`
	Type          string          `json:"type"`
	Key           string          `json:"key"`
	CorrelationID string          `json:"correlation_id"`
	OccurredAt    time.Time       `json:"occurred_at"`
	Data          json.RawMessage `json:"data"`
}

// Table returns the DDL for a service's outbox.
func Table(schema string) string {
	return `CREATE TABLE IF NOT EXISTS ` + schema + `.outbox(
	  id BIGSERIAL PRIMARY KEY, stream TEXT NOT NULL, body JSONB NOT NULL, published_at TIMESTAMPTZ);
	CREATE INDEX IF NOT EXISTS outbox_pending_` + schema + ` ON ` + schema + `.outbox(id) WHERE published_at IS NULL;`
}

// Emit stores an event in the same transaction as the state change (no dual write).
func Emit(ctx context.Context, tx *sql.Tx, schema, stream, typ, key string, data any) error {
	d, err := json.Marshal(data)
	if err != nil {
		return err
	}
	b, err := json.Marshal(Event{platform.NewID("evt"), typ, key, platform.CID(ctx), time.Now().UTC(), d})
	if err != nil {
		return err
	}
	_, err = tx.ExecContext(ctx, "INSERT INTO "+schema+".outbox(stream,body) VALUES($1,$2)", stream, string(b))
	return err
}

// Relay publishes pending rows in id order. An advisory lock keeps one active relay per outbox.
// For one SKU, ids follow commit order because the stock row lock is held until commit.
func Relay(ctx context.Context, db *sql.DB, rdb *redis.Client, schema string) {
	platform.Every(ctx, 50*time.Millisecond, "outbox-relay", func(ctx context.Context) error {
		tx, err := db.BeginTx(ctx, nil)
		if err != nil {
			return err
		}
		defer tx.Rollback()
		var locked bool
		if err = tx.QueryRow("SELECT pg_try_advisory_xact_lock(hashtext($1))", schema).Scan(&locked); err != nil || !locked {
			return err
		}
		rows, err := tx.Query("SELECT id,stream,body FROM " + schema + ".outbox WHERE published_at IS NULL ORDER BY id LIMIT 500")
		if err != nil {
			return err
		}
		pipe := rdb.Pipeline()
		var last []int64
		for rows.Next() {
			var id int64
			var stream, body string
			if err = rows.Scan(&id, &stream, &body); err != nil {
				return err
			}
			pipe.XAdd(ctx, &redis.XAddArgs{Stream: stream, Values: map[string]any{"body": body}})
			last = append(last, id)
		}
		if err = rows.Err(); err != nil || len(last) == 0 {
			return err
		}
		if _, err = pipe.Exec(ctx); err != nil {
			return err
		}
		// crash before commit => republish; consumers are idempotent
		if _, err = tx.Exec("UPDATE "+schema+".outbox SET published_at=now() WHERE id=ANY($1)", pq.Array(last)); err != nil {
			return err
		}
		return tx.Commit()
	})
}

type Handler func(context.Context, Event) error

// Consume runs a consumer group. Failed messages stay pending, are reclaimed, and go to the DLQ after 5 tries.
func Consume(ctx context.Context, rdb *redis.Client, stream, group string, h Handler) {
	me := platform.NewID("c")
	for ctx.Err() == nil {
		err := rdb.XGroupCreateMkStream(ctx, stream, group, "0").Err()
		if err == nil || strings.HasPrefix(err.Error(), "BUSYGROUP") {
			break
		}
		time.Sleep(time.Second)
	}
	for ctx.Err() == nil {
		msgs, _, err := rdb.XAutoClaim(ctx, &redis.XAutoClaimArgs{Stream: stream, Group: group, Consumer: me,
			MinIdle: 5 * time.Second, Start: "0", Count: 100}).Result()
		if err == nil {
			handle(ctx, rdb, stream, group, msgs, h)
		}
		res, err := rdb.XReadGroup(ctx, &redis.XReadGroupArgs{Group: group, Consumer: me,
			Streams: []string{stream, ">"}, Count: 100, Block: 500 * time.Millisecond}).Result()
		if err != nil {
			if !errors.Is(err, redis.Nil) && ctx.Err() == nil {
				slog.Error("consumer read failed", "stream", stream, "err", err.Error())
				time.Sleep(time.Second)
			}
			continue
		}
		handle(ctx, rdb, stream, group, res[0].Messages, h)
	}
}

func Parse(m redis.XMessage) (Event, error) {
	var e Event
	s, _ := m.Values["body"].(string)
	return e, json.Unmarshal([]byte(s), &e)
}

func handle(ctx context.Context, rdb *redis.Client, stream, group string, msgs []redis.XMessage, h Handler) {
	for _, m := range msgs {
		e, err := Parse(m)
		if err == nil {
			err = h(platform.WithCID(ctx, e.CorrelationID), e)
		}
		if err != nil {
			slog.Error("consume failed", "stream", stream, "request_id", e.CorrelationID, "err", err.Error())
			p, _ := rdb.XPendingExt(ctx, &redis.XPendingExtArgs{Stream: stream, Group: group, Start: m.ID, End: m.ID, Count: 1}).Result()
			if len(p) == 0 || p[0].RetryCount < 5 {
				continue
			}
			if rdb.XAdd(ctx, &redis.XAddArgs{Stream: DLQ, Values: map[string]any{"body": m.Values["body"], "stream": stream}}).Err() != nil {
				continue
			}
		}
		rdb.XAck(ctx, stream, group, m.ID)
	}
}

// ReplayDLQ moves dead letters back to their source stream.
func ReplayDLQ(ctx context.Context, rdb *redis.Client) (int, error) {
	msgs, err := rdb.XRange(ctx, DLQ, "-", "+").Result()
	if err != nil {
		return 0, err
	}
	for i, m := range msgs {
		stream, _ := m.Values["stream"].(string)
		if err := rdb.XAdd(ctx, &redis.XAddArgs{Stream: stream, Values: map[string]any{"body": m.Values["body"]}}).Err(); err != nil {
			return i, err
		}
		rdb.XDel(ctx, DLQ, m.ID)
	}
	return len(msgs), nil
}
