// Package payment is a mock provider: delayed, signed, duplicated, failing and dropped webhooks.
package payment

import (
	"bytes"
	"context"
	"encoding/json"
	"math/rand/v2"
	"net/http"
	"sync"
	"time"

	"blinkut/internal/checkout"
	"blinkut/internal/platform"
)

func New(ctx context.Context, cfg platform.Config) (http.Handler, error) {
	var seen sync.Map
	mux := http.NewServeMux()
	mux.HandleFunc("POST /charges", platform.Internal(cfg, func(w http.ResponseWriter, r *http.Request) {
		var in struct {
			OrderID    string `json:"order_id"`
			WebhookURL string `json:"webhook_url"`
		}
		if platform.Decode(r, &in) != nil {
			platform.Fail(w, 400, "bad body")
			return
		}
		if _, dup := seen.LoadOrStore(in.OrderID, true); !dup && rand.IntN(100) >= cfg.DropPct {
			status := "succeeded"
			if rand.IntN(100) < cfg.FailPct {
				status = "failed"
			}
			go deliver(ctx, cfg, in.WebhookURL, in.OrderID, status)
		}
		platform.JSON(w, 202, map[string]bool{"accepted": true})
	}))
	mux.HandleFunc("POST /refunds", platform.Internal(cfg, func(w http.ResponseWriter, r *http.Request) {
		platform.Log(r.Context()).Info("refund issued")
		platform.JSON(w, 200, map[string]bool{"refunded": true})
	}))
	return platform.Wrap("payment", mux), nil
}

func deliver(ctx context.Context, cfg platform.Config, url, order, status string) {
	body, _ := json.Marshal(map[string]string{"event_id": "pay_" + order + "_" + status, "order_id": order, "status": status})
	time.Sleep(time.Duration(300+rand.IntN(2000)) * time.Millisecond)
	sends := 1
	if rand.IntN(100) < 10 {
		sends = 2
	}
	for attempt := 0; attempt < 6 && sends > 0 && ctx.Err() == nil; attempt++ {
		req, _ := http.NewRequestWithContext(ctx, "POST", url, bytes.NewReader(body))
		req.Header.Set("X-Signature", checkout.Sign(cfg.WebhookSecret, time.Now().Unix(), body))
		res, err := http.DefaultClient.Do(req)
		if err == nil {
			res.Body.Close()
			if res.StatusCode < 300 {
				sends--
				continue
			}
		}
		time.Sleep(time.Duration(1<<attempt) * 200 * time.Millisecond)
	}
}
