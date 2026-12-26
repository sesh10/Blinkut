package test

import (
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"blinkut/internal/catalog"
	"blinkut/internal/checkout"
	"blinkut/internal/gateway"
	"blinkut/internal/inventory"
	"blinkut/internal/notify"
	"blinkut/internal/payment"
	"blinkut/internal/platform"
)

func boot(t *testing.T, ctx context.Context, cfg platform.Config) (string, platform.Config) {
	if os.Getenv("DEBUG") == "" {
		slog.SetDefault(slog.New(slog.NewTextHandler(io.Discard, nil)))
	}
	var srv [6]*httptest.Server
	var url [6]string
	for i := range srv {
		srv[i] = httptest.NewUnstartedServer(nil)
		url[i] = "http://" + srv[i].Listener.Addr().String()
	}
	cfg.CatalogURL, cfg.InventoryURL, cfg.CheckoutURL, cfg.PaymentURL = url[1], url[2], url[3], url[4]
	cfg.WebhookURL = url[0] + "/api/payments/webhook"
	for i, f := range []func(context.Context, platform.Config) (http.Handler, error){
		gateway.New, catalog.New, inventory.New, checkout.New, payment.New, notify.New} {
		h, err := f(ctx, cfg)
		if err != nil {
			t.Fatal(err)
		}
		srv[i].Config.Handler = h
		srv[i].Start()
	}
	return url[0], cfg
}

// Reserve rate on ONE hot row, straight at inventory (no gateway limits). Logged, not asserted.
func TestHotRowThroughput(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	cfg := platform.Load()
	cfg.EvalEnabled = true
	gw, cfg := boot(t, ctx, cfg)
	store := platform.NewID("hot")
	do("POST", gw+"/api/eval/setup", map[string]any{"store_id": store, "product_id": "p", "stock": 1000000, "users": 0}, nil)
	var ok atomic.Int64
	var wg sync.WaitGroup
	end := time.Now().Add(6 * time.Second)
	for range 64 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for time.Now().Before(end) {
				c, _ := do("POST", cfg.InventoryURL+"/internal/reservations",
					map[string]any{"store_id": store, "product_id": "p", "qty": 1, "user_id": "u"}, map[string]string{"X-Internal-Token": cfg.InternalToken})
				if c == 201 {
					ok.Add(1)
				}
			}
		}()
	}
	wg.Wait()
	_, a := do("GET", gw+"/api/eval/stock?store_id="+store+"&product_id=p", nil, nil)
	t.Logf("HOT ROW: %d reserves/s, audit %v", ok.Load()/6, a)
	if a["oversell"].(float64) != 0 || a["held"].(float64) != float64(ok.Load()) {
		t.Fatal("audit mismatch")
	}
}

// A burst of paid orders must drain quickly. Webhooks are sent by the test; the saga runner does the confirming.
func TestSagaDrain(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	cfg := platform.Load()
	cfg.EvalEnabled, cfg.DropPct, cfg.AdmitRPS, cfg.AdmitBurst, cfg.MaxInflight = true, 100, 1000000, 1000000, 1000
	gw, cfg := boot(t, ctx, cfg)
	const n = 1500
	store := platform.NewID("drain")
	_, out := do("POST", gw+"/api/eval/setup", map[string]any{"store_id": store, "product_id": "p", "stock": n, "users": n}, nil)
	sem := make(chan struct{}, 64)
	var wg sync.WaitGroup
	orders := make([]string, n)
	for i, u := range out["users"].([]any) {
		wg.Add(1)
		sem <- struct{}{}
		go func() {
			defer wg.Done()
			defer func() { <-sem }()
			h := map[string]string{"Authorization": "Bearer " + u.(map[string]any)["token"].(string)}
			_, r := do("POST", gw+"/api/cart/reserve", map[string]any{"store_id": store, "product_id": "p", "qty": 1}, h)
			id, _ := r["reservation_id"].(string)
			h["Idempotency-Key"] = id
			_, o := do("POST", gw+"/api/checkout", map[string]any{"reservation_id": id}, h)
			orders[i], _ = o["id"].(string)
		}()
	}
	wg.Wait()
	start := time.Now()
	for _, id := range orders {
		wg.Add(1)
		sem <- struct{}{}
		go func() {
			defer wg.Done()
			defer func() { <-sem }()
			body, _ := json.Marshal(map[string]string{"event_id": id + "ok", "order_id": id, "status": "succeeded"})
			do("POST", gw+"/api/payments/webhook", body, map[string]string{"X-Signature": checkout.Sign(cfg.WebhookSecret, time.Now().Unix(), body)})
		}()
	}
	wg.Wait()
	var conf float64
	for time.Since(start) < 60*time.Second && conf < n {
		time.Sleep(250 * time.Millisecond)
		_, a := do("GET", gw+"/api/eval/stock?store_id="+store+"&product_id=p", nil, nil)
		conf, _ = a["confirmed"].(float64)
	}
	d := time.Since(start)
	t.Logf("SAGA DRAIN: %.0f of %d confirmed, %.1fs (%.0f orders/s)", conf, n, d.Seconds(), conf/d.Seconds())
	if conf < n {
		t.Fatal("not all orders confirmed")
	}
}
