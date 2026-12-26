// End-to-end tests. Need Postgres and Redis (DATABASE_URL, REDIS_URL).
package test

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"sync"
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

var client = &http.Client{Transport: &http.Transport{MaxIdleConnsPerHost: 1100}}

func do(method, url string, body any, h map[string]string) (int, map[string]any) {
	b, ok := body.([]byte)
	if !ok {
		b, _ = json.Marshal(body)
	}
	req, _ := http.NewRequest(method, url, bytes.NewReader(b))
	for k, v := range h {
		req.Header.Set(k, v)
	}
	res, err := client.Do(req)
	if err != nil {
		return 0, nil
	}
	defer res.Body.Close()
	out := map[string]any{}
	raw, _ := io.ReadAll(res.Body)
	json.Unmarshal(raw, &out)
	return res.StatusCode, out
}

func eventually(t *testing.T, what string, fn func() bool) {
	t.Helper()
	for end := time.Now().Add(15 * time.Second); time.Now().Before(end); time.Sleep(100 * time.Millisecond) {
		if fn() {
			return
		}
	}
	t.Fatal("timed out: " + what)
}

func TestFlashSale(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	slog.SetDefault(slog.New(slog.NewTextHandler(io.Discard, nil)))
	cfg := platform.Load()
	cfg.EvalEnabled, cfg.DropPct, cfg.PaymentTimeout = true, 100, 4*time.Second // test sends webhooks itself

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
	gw, store := url[0], platform.NewID("store")

	code, out := do("POST", gw+"/api/eval/setup", map[string]any{"store_id": store, "product_id": "p1", "stock": 100, "users": 1000}, nil)
	if code != 200 {
		t.Fatal("setup", code, out)
	}
	type buyer struct{ token, res string }
	var buyers []*buyer
	for _, u := range out["users"].([]any) {
		buyers = append(buyers, &buyer{token: u.(map[string]any)["token"].(string)})
	}
	var wg sync.WaitGroup
	var mu sync.Mutex
	codes := map[int]int{}
	var won []*buyer
	for _, b := range buyers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			c, o := do("POST", gw+"/api/cart/reserve", map[string]any{"store_id": store, "product_id": "p1", "qty": 1},
				map[string]string{"Authorization": "Bearer " + b.token})
			mu.Lock()
			defer mu.Unlock()
			codes[c]++
			if c == 201 {
				b.res = o["reservation_id"].(string)
				won = append(won, b)
			}
		}()
	}
	wg.Wait()
	t.Log("reserve status codes:", codes)
	if codes[201] != 100 || codes[409]+codes[429] != 900 {
		t.Fatal("want exactly 100 reservations, the rest sold out or shed:", codes)
	}

	auth := func(b *buyer, key string) map[string]string {
		return map[string]string{"Authorization": "Bearer " + b.token, "Idempotency-Key": key}
	}
	checkoutOne := func(b *buyer) string {
		ids := map[any]bool{}
		for range 10 { // concurrent duplicates must yield one order
			wg.Add(1)
			go func() {
				defer wg.Done()
				c, o := do("POST", gw+"/api/checkout", map[string]any{"reservation_id": b.res}, auth(b, "k-"+b.res))
				mu.Lock()
				defer mu.Unlock()
				if c == 200 {
					ids[o["id"]] = true
				}
			}()
		}
		wg.Wait()
		if len(ids) != 1 {
			t.Fatal("expected one order, got", ids)
		}
		for id := range ids {
			return id.(string)
		}
		return ""
	}
	paid, failed, silent := won[0], won[1], won[2]
	a, b, c := checkoutOne(paid), checkoutOne(failed), checkoutOne(silent)

	send := func(order, status, secret string) int {
		body, _ := json.Marshal(map[string]string{"event_id": order + status, "order_id": order, "status": status})
		code, _ := do("POST", gw+"/api/payments/webhook", body, map[string]string{"X-Signature": checkout.Sign(secret, time.Now().Unix(), body)})
		return code
	}
	status := func(u *buyer, id, want string) {
		eventually(t, id+" -> "+want, func() bool {
			_, o := do("GET", gw+"/api/orders/"+id, nil, auth(u, ""))
			return o["status"] == want
		})
	}
	if send(a, "succeeded", "wrong") != 401 {
		t.Fatal("bad signature accepted")
	}
	for range 3 {
		if send(a, "succeeded", cfg.WebhookSecret) != 200 {
			t.Fatal("webhook rejected")
		}
	}
	send(b, "failed", cfg.WebhookSecret)
	status(paid, a, "CONFIRMED")
	status(failed, b, "CANCELLED")
	status(silent, c, "CANCELLED") // payment timeout
	send(c, "succeeded", cfg.WebhookSecret)
	status(silent, c, "REFUNDED") // late payment is refunded, never confirmed

	_, audit := do("GET", gw+"/api/eval/stock?store_id="+store+"&product_id=p1", nil, nil)
	t.Log("audit:", audit)
	av, held, conf := audit["available"].(float64), audit["held"].(float64), audit["confirmed"].(float64)
	if av+held+conf != 100 || conf != 1 || av != 2 || audit["oversell"].(float64) != 0 {
		t.Fatal("invariant broken", audit)
	}
	eventually(t, "read model converges", func() bool {
		_, o := do("GET", gw+"/api/stores/"+store+"/products", nil, nil)
		l, _ := o["products"].([]any)
		return len(l) == 1 && l[0].(map[string]any)["available"] == float64(2)
	})
	rdb, _ := platform.Redis(cfg.RedisURL)
	if n, err := catalog.Replay(ctx, rdb); err != nil || n == 0 {
		t.Fatal("replay", n, err)
	}
	_, o := do("GET", gw+"/api/stores/"+store+"/products?after=replay", nil, nil)
	if l, _ := o["products"].([]any); len(l) != 1 || l[0].(map[string]any)["available"] != float64(2) {
		t.Fatal("read model differs after replay", o)
	}
}
