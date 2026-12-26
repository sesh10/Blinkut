// Package gateway is the only public service: auth, rate limiting, waiting room, backpressure and routing.
package gateway

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httputil"
	"net/url"
	"strconv"
	"strings"
	"time"

	"blinkut/internal/platform"

	"github.com/redis/go-redis/v9"
)

// Per-user token bucket. Returns 1 if allowed.
var limit = redis.NewScript(`
local t = redis.call('TIME'); local now = t[1] + t[2]/1e6
local rate, burst = tonumber(ARGV[1]), tonumber(ARGV[2])
local s = redis.call('HMGET', KEYS[1], 'n', 't')
local n = math.min(burst, (tonumber(s[1]) or burst) + (now - (tonumber(s[2]) or now)) * rate)
local ok = 0
if n >= 1 then n = n - 1; ok = 1 end
redis.call('HSET', KEYS[1], 'n', n, 't', now); redis.call('EXPIRE', KEYS[1], 60)
return ok`)

// FIFO waiting room per store+product. Each user gets a ticket; tickets are admitted at a fixed rate.
// Returns 0 when admitted, otherwise the seconds to wait.
var room = redis.NewScript(`
local t = redis.call('TIME'); local now = t[1] + t[2]/1e6
local rate, burst = tonumber(ARGV[1]), tonumber(ARGV[2])
local s = redis.call('HMGET', KEYS[1], 'seq', 'adm', 't')
local seq = tonumber(s[1]) or 0
local adm = (tonumber(s[2]) or burst) + (now - (tonumber(s[3]) or now)) * rate
local ticket = tonumber(redis.call('GET', KEYS[2]))
if not ticket then seq = seq + 1; ticket = seq; redis.call('SET', KEYS[2], ticket, 'EX', 60) end
adm = math.min(adm, seq + burst)
redis.call('HSET', KEYS[1], 'seq', seq, 'adm', adm, 't', now); redis.call('EXPIRE', KEYS[1], 600)
if ticket <= adm then redis.call('DEL', KEYS[2]); return 0 end
return math.ceil((ticket - adm) / rate)`)

func New(ctx context.Context, cfg platform.Config) (http.Handler, error) {
	rdb, err := platform.Redis(cfg.RedisURL)
	if err != nil {
		return nil, err
	}
	proxy := func(target string) *httputil.ReverseProxy {
		u, _ := url.Parse(target)
		return &httputil.ReverseProxy{
			Rewrite: func(p *httputil.ProxyRequest) {
				p.SetURL(u)
				p.Out.Header.Set("X-Request-ID", platform.CID(p.In.Context()))
			},
			ModifyResponse: func(res *http.Response) error { res.Header.Del("X-Request-ID"); return nil },
			Transport:      &http.Transport{MaxIdleConnsPerHost: 256, ResponseHeaderTimeout: 5 * time.Second},
			ErrorHandler: func(w http.ResponseWriter, _ *http.Request, err error) {
				platform.Fail(w, 503, "upstream unavailable: "+err.Error())
			},
		}
	}
	catalog, checkout := proxy(cfg.CatalogURL), proxy(cfg.CheckoutURL)

	// authed replaces any client-supplied identity headers with the verified user.
	authed := func(h http.HandlerFunc) http.HandlerFunc {
		return func(w http.ResponseWriter, r *http.Request) {
			user, err := platform.Verify(cfg.TokenSecret, strings.TrimPrefix(r.Header.Get("Authorization"), "Bearer "))
			if err != nil {
				platform.Fail(w, 401, "unauthorized")
				return
			}
			ok, err := limit.Run(r.Context(), rdb, []string{"rl:" + user}, cfg.RateRPS, cfg.RateBurst).Int()
			if err == nil && ok == 0 {
				platform.Fail(w, 429, "rate limited")
				return
			}
			r.Header.Set("X-User-ID", user)
			r.Header.Set("X-Internal-Token", cfg.InternalToken)
			h(w, r)
		}
	}

	inflight := make(chan struct{}, cfg.MaxInflight)
	slog.Info("gateway started", "shed_wait_ms", cfg.ShedWait.Milliseconds(), "max_inflight", cfg.MaxInflight,
		"user_rps", cfg.RateRPS, "admit_rps", cfg.AdmitRPS, "admit_burst", cfg.AdmitBurst, "eval", cfg.EvalEnabled)
	reserve := func(w http.ResponseWriter, r *http.Request) {
		var in map[string]any
		body, err := io.ReadAll(io.LimitReader(r.Body, 4096))
		if err != nil || json.Unmarshal(body, &in) != nil {
			platform.Fail(w, 400, "bad body")
			return
		}
		user := r.Header.Get("X-User-ID")
		sku, _ := json.Marshal([]any{in["store_id"], in["product_id"]})
		wait, err := room.Run(r.Context(), rdb, []string{"wr:{" + string(sku) + "}", "wr:{" + string(sku) + "}:" + user},
			cfg.AdmitRPS, cfg.AdmitBurst).Int()
		if err == nil && wait > 0 {
			w.Header().Set("Retry-After", strconv.Itoa(wait))
			platform.Fail(w, 429, "in waiting room")
			return
		}
		select { // bulkhead: wait briefly, then shed instead of queueing without bound
		case inflight <- struct{}{}:
			defer func() { <-inflight }()
		case <-time.After(cfg.ShedWait):
			platform.Fail(w, 429, "busy, retry")
			return
		}
		in["user_id"] = user // overwrite anything the client sent
		var out map[string]any
		code, err := platform.Call(r.Context(), cfg, "POST", cfg.InventoryURL+"/internal/reservations", in, &out)
		switch {
		case err != nil:
			platform.Fail(w, 429, "inventory slow: "+err.Error())
		case code == 201:
			platform.JSON(w, 201, out)
		case code == 409:
			platform.Fail(w, 409, "sold out")
		case code == 429:
			platform.Fail(w, 429, "inventory busy")
		case code == 400:
			platform.Fail(w, 400, "invalid request")
		default:
			platform.Fail(w, 503, "inventory error")
		}
	}

	mux := http.NewServeMux()
	mux.Handle("GET /api/stores/{storeId}/products", catalog)
	mux.HandleFunc("POST /api/cart/reserve", authed(reserve))
	mux.HandleFunc("POST /api/checkout", authed(checkout.ServeHTTP))
	mux.HandleFunc("GET /api/orders/{id}", authed(checkout.ServeHTTP))
	mux.Handle("POST /api/payments/webhook", checkout)

	if cfg.EvalEnabled {
		mux.HandleFunc("POST /api/eval/setup", func(w http.ResponseWriter, r *http.Request) {
			var in struct {
				StoreID   string `json:"store_id"`
				ProductID string `json:"product_id"`
				Stock     int    `json:"stock"`
				Users     int    `json:"users"`
			}
			if platform.Decode(r, &in) != nil || in.Users < 0 || in.Users > 20000 {
				platform.Fail(w, 400, "bad body")
				return
			}
			code, err := platform.Call(r.Context(), cfg, "POST", cfg.InventoryURL+"/internal/setup", in, nil)
			if err != nil || code != 200 {
				platform.Fail(w, 502, "setup failed")
				return
			}
			sku, _ := json.Marshal([]any{in.StoreID, in.ProductID})
			rdb.Del(r.Context(), "wr:{"+string(sku)+"}")
			users := []map[string]string{}
			for range in.Users {
				id := platform.NewID("usr")
				users = append(users, map[string]string{"id": id, "token": platform.Mint(cfg.TokenSecret, id, 24*time.Hour)})
			}
			platform.JSON(w, 200, map[string]any{"users": users})
		})
		mux.HandleFunc("GET /api/eval/stock", func(w http.ResponseWriter, r *http.Request) {
			var out json.RawMessage
			code, err := platform.Call(r.Context(), cfg, "GET", cfg.InventoryURL+"/internal/stock?"+r.URL.RawQuery, nil, &out)
			if err != nil || code != 200 {
				platform.Fail(w, 502, "audit failed")
				return
			}
			io.Copy(w, bytes.NewReader(out))
		})
	}
	return platform.Wrap("gateway", mux), nil
}
