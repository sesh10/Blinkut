// Package platform holds config, logging, metrics, auth and HTTP plumbing shared by all services.
package platform

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"database/sql"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"os"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	_ "github.com/lib/pq"
	"github.com/redis/go-redis/v9"
)

type Config struct {
	DatabaseURL, RedisURL                                         string
	InternalToken, TokenSecret, WebhookSecret                     string
	InventoryURL, CatalogURL, CheckoutURL, PaymentURL, WebhookURL string
	EvalEnabled                                                   bool
	ReservationTTL, PaymentTimeout                                time.Duration
	RateRPS, RateBurst, AdmitRPS, AdmitBurst, MaxInflight         int
	FailPct, DropPct                                              int
	AsyncReserve                                                  bool
	PerSKU                                                        int
	ShedWait, GateWait                                            time.Duration
}

func env(k, d string) string {
	if v := os.Getenv(k); v != "" {
		return v
	}
	return d
}

func envInt(k string, d int) int {
	if n, err := strconv.Atoi(os.Getenv(k)); err == nil {
		return n
	}
	return d
}

func Load() Config {
	return Config{
		DatabaseURL:    env("DATABASE_URL", "postgres://postgres:postgres@localhost:5432/blinkut?sslmode=disable"),
		RedisURL:       env("REDIS_URL", "redis://localhost:6379/0"),
		InternalToken:  env("INTERNAL_TOKEN", "dev-internal"),
		TokenSecret:    env("TOKEN_SECRET", "dev-token-secret"),
		WebhookSecret:  env("WEBHOOK_SECRET", "whsec_aiopen_r2_test"),
		InventoryURL:   env("INVENTORY_URL", "http://localhost:8082"),
		CatalogURL:     env("CATALOG_URL", "http://localhost:8081"),
		CheckoutURL:    env("CHECKOUT_URL", "http://localhost:8083"),
		PaymentURL:     env("PAYMENT_URL", "http://localhost:8084"),
		WebhookURL:     env("WEBHOOK_URL", "http://localhost:8080/api/payments/webhook"),
		EvalEnabled:    os.Getenv("EVAL_ENABLED") == "true",
		ReservationTTL: time.Duration(envInt("RESERVATION_TTL_S", 120)) * time.Second,
		PaymentTimeout: time.Duration(envInt("PAYMENT_TIMEOUT_S", 30)) * time.Second,
		RateRPS:        envInt("RATE_RPS", 20), RateBurst: envInt("RATE_BURST", 40),
		AdmitRPS: envInt("ADMIT_RPS", 500), AdmitBurst: envInt("ADMIT_BURST", 1000),
		MaxInflight: envInt("MAX_INFLIGHT", 256), AsyncReserve: os.Getenv("RESERVE_ASYNC_COMMIT") == "true", PerSKU: envInt("RESERVE_PER_SKU", 4),
		ShedWait: time.Duration(envInt("SHED_WAIT_MS", 750)) * time.Millisecond,
		GateWait: time.Duration(envInt("GATE_WAIT_MS", 1000)) * time.Millisecond,
		FailPct:  envInt("PAY_FAIL_PCT", 10), DropPct: envInt("PAY_DROP_PCT", 3),
	}
}

func NewID(prefix string) string {
	b := make([]byte, 12)
	rand.Read(b)
	return prefix + "_" + hex.EncodeToString(b)
}

type cidKey struct{}

func WithCID(ctx context.Context, id string) context.Context {
	return context.WithValue(ctx, cidKey{}, id)
}
func CID(ctx context.Context) string       { s, _ := ctx.Value(cidKey{}).(string); return s }
func Log(ctx context.Context) *slog.Logger { return slog.With("request_id", CID(ctx)) }

// InitLog writes JSON logs to stdout and, if LOG_DIR is set, to a file the ops MCP server reads.
func InitLog(service string) {
	var w io.Writer = os.Stdout
	if dir := os.Getenv("LOG_DIR"); dir != "" {
		f, err := os.OpenFile(dir+"/"+service+".log", os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o644)
		if err == nil {
			w = io.MultiWriter(os.Stdout, f)
		}
	}
	slog.SetDefault(slog.New(slog.NewJSONHandler(w, nil)).With("service", service))
}

// ---- RED metrics in Prometheus text format ----

var buckets = []float64{.005, .01, .025, .05, .1, .25, .5, 1, 2.5}

type series struct {
	n   uint64
	sum float64
	b   [9]uint64
}

var (
	mu  sync.Mutex
	red = map[string]*series{}
)

func observe(labels string, d float64) {
	mu.Lock()
	defer mu.Unlock()
	s := red[labels]
	if s == nil {
		s = &series{}
		red[labels] = s
	}
	s.n++
	s.sum += d
	for i, le := range buckets {
		if d <= le {
			s.b[i]++
		}
	}
}

func metrics(w http.ResponseWriter, _ *http.Request) {
	mu.Lock()
	defer mu.Unlock()
	keys := make([]string, 0, len(red))
	for k := range red {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	for _, k := range keys {
		s := red[k]
		fmt.Fprintf(w, "http_requests_total{%s} %d\n", k, s.n)
		for i, le := range buckets {
			fmt.Fprintf(w, "http_request_duration_seconds_bucket{%s,le=\"%g\"} %d\n", k, le, s.b[i])
		}
		fmt.Fprintf(w, "http_request_duration_seconds_bucket{%s,le=\"+Inf\"} %d\n", k, s.n)
		fmt.Fprintf(w, "http_request_duration_seconds_sum{%s} %g\nhttp_request_duration_seconds_count{%s} %d\n", k, s.sum, k, s.n)
	}
}

type recorder struct {
	http.ResponseWriter
	code int
	err  string
}

func (r *recorder) WriteHeader(c int) { r.code = c; r.ResponseWriter.WriteHeader(c) }

// Wrap adds correlation IDs, access logs, metrics and health endpoints.
func Wrap(service string, mux *http.ServeMux) http.Handler {
	mux.HandleFunc("GET /metrics", metrics)
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) { w.Write([]byte("ok")) })
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		id := r.Header.Get("X-Request-ID")
		if id == "" {
			id = NewID("req")
		}
		w.Header().Set("X-Request-ID", id)
		r = r.WithContext(WithCID(r.Context(), id))
		rec := &recorder{ResponseWriter: w, code: 200}
		start := time.Now()
		mux.ServeHTTP(rec, r)
		if r.URL.Path == "/metrics" || r.URL.Path == "/healthz" {
			return
		}
		d := time.Since(start)
		observe(fmt.Sprintf("service=%q,route=%q,status=\"%d\"", service, r.Pattern, rec.code), d.Seconds())
		level := slog.LevelInfo
		if rec.code >= 500 {
			level = slog.LevelError
		} else if rec.code >= 400 {
			level = slog.LevelWarn
		}
		slog.Log(r.Context(), level, "request", "service", service, "request_id", id, "route", r.Pattern,
			"status", rec.code, "ms", d.Milliseconds(), "err", rec.err)
	})
}

func JSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	json.NewEncoder(w).Encode(v)
}

func Fail(w http.ResponseWriter, code int, msg string) {
	if rec, ok := w.(*recorder); ok {
		rec.err = msg
	}
	if code == 429 && w.Header().Get("Retry-After") == "" {
		w.Header().Set("Retry-After", "1")
	}
	JSON(w, code, map[string]string{"error": msg})
}

func Decode(r *http.Request, v any) error {
	return json.NewDecoder(io.LimitReader(r.Body, 1<<20)).Decode(v)
}

var client = &http.Client{Timeout: 3 * time.Second, Transport: &http.Transport{MaxIdleConnsPerHost: 256}}

// Call makes an internal JSON request, propagating the correlation ID and service token.
func Call(ctx context.Context, cfg Config, method, url string, body, out any) (int, error) {
	b, _ := json.Marshal(body)
	req, err := http.NewRequestWithContext(ctx, method, url, bytes.NewReader(b))
	if err != nil {
		return 0, err
	}
	req.Header.Set("X-Request-ID", CID(ctx))
	req.Header.Set("X-Internal-Token", cfg.InternalToken)
	res, err := client.Do(req)
	if err != nil {
		return 0, err
	}
	defer res.Body.Close()
	data, err := io.ReadAll(res.Body)
	if err == nil && out != nil && res.StatusCode < 300 {
		err = json.Unmarshal(data, out)
	}
	return res.StatusCode, err
}

// Internal rejects requests that do not carry the service token.
func Internal(cfg Config, h http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if !hmac.Equal([]byte(r.Header.Get("X-Internal-Token")), []byte(cfg.InternalToken)) {
			Fail(w, 401, "internal only")
			return
		}
		h(w, r)
	}
}

// ---- user tokens ----

func HMACHex(secret, msg string) string {
	m := hmac.New(sha256.New, []byte(secret))
	m.Write([]byte(msg))
	return hex.EncodeToString(m.Sum(nil))
}

func Mint(secret, user string, ttl time.Duration) string {
	p := base64.RawURLEncoding.EncodeToString([]byte(fmt.Sprintf("%s|%d", user, time.Now().Add(ttl).Unix())))
	return p + "." + HMACHex(secret, p)
}

func Verify(secret, token string) (string, error) {
	p, sig, ok := strings.Cut(token, ".")
	if !ok || !hmac.Equal([]byte(sig), []byte(HMACHex(secret, p))) {
		return "", errors.New("bad token")
	}
	raw, err := base64.RawURLEncoding.DecodeString(p)
	if err != nil {
		return "", err
	}
	user, exp, _ := strings.Cut(string(raw), "|")
	if n, _ := strconv.ParseInt(exp, 10, 64); time.Now().Unix() > n {
		return "", errors.New("token expired")
	}
	return user, nil
}

// ---- stores ----

func OpenDB(ctx context.Context, url, migration string) (*sql.DB, error) {
	db, err := sql.Open("postgres", url)
	if err != nil {
		return nil, err
	}
	db.SetMaxOpenConns(envInt("DB_CONNS", 50))
	db.SetMaxIdleConns(envInt("DB_CONNS", 50))
	for i := 0; ; i++ {
		if err = db.PingContext(ctx); err == nil {
			break
		}
		if i > 30 {
			return nil, err
		}
		time.Sleep(time.Second)
	}
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()
	if _, err = tx.Exec("SELECT pg_advisory_xact_lock(1)"); err != nil {
		return nil, err
	}
	if _, err = tx.Exec(migration); err != nil {
		return nil, err
	}
	return db, tx.Commit()
}

func Redis(url string) (*redis.Client, error) {
	o, err := redis.ParseURL(url)
	if err != nil {
		return nil, err
	}
	o.PoolSize = 100
	return redis.NewClient(o), nil
}

// Every runs fn on an interval until ctx ends.
func Every(ctx context.Context, d time.Duration, name string, fn func(context.Context) error) {
	t := time.NewTicker(d)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			if err := fn(ctx); err != nil && ctx.Err() == nil {
				slog.Error("background job failed", "job", name, "err", err.Error())
			}
		}
	}
}
