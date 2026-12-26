// Package checkout runs the order saga. All saga state is in Postgres, so a crash at any step resumes.
//
//	CREATED -> PENDING_PAYMENT -> PAID -> CONFIRMED
//	   |             |             `----> REFUNDING -> REFUNDED   (stock lost, or payment arrived late)
//	   `-------------`-> CANCELLING -> CANCELLED                  (payment failed or timed out)
package checkout

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"time"

	"blinkut/internal/events"
	"blinkut/internal/platform"
)

var schema = `CREATE SCHEMA IF NOT EXISTS checkout;
CREATE TABLE IF NOT EXISTS checkout.orders(
  id TEXT PRIMARY KEY, user_id TEXT NOT NULL, reservation_id TEXT NOT NULL, idem_key TEXT NOT NULL,
  status TEXT NOT NULL DEFAULT 'CREATED', reason TEXT NOT NULL DEFAULT '', correlation_id TEXT NOT NULL,
  payment_deadline TIMESTAMPTZ NOT NULL, next_attempt_at TIMESTAMPTZ NOT NULL,
  UNIQUE(user_id, idem_key), UNIQUE(user_id, reservation_id));
CREATE INDEX IF NOT EXISTS orders_due ON checkout.orders(next_attempt_at)
  WHERE status NOT IN ('CONFIRMED','CANCELLED','REFUNDED');
CREATE TABLE IF NOT EXISTS checkout.webhook_seen(event_id TEXT PRIMARY KEY);
` + events.Table("checkout")

type Order struct {
	ID                string `json:"id"`
	Status            string `json:"status"`
	Reason            string `json:"reason,omitempty"`
	ReservationID     string `json:"reservation_id"`
	userID, idem, cid string
	deadline          time.Time
}

type svc struct {
	db  *sql.DB
	cfg platform.Config
}

func New(ctx context.Context, cfg platform.Config) (http.Handler, error) {
	db, err := platform.OpenDB(ctx, cfg.DatabaseURL, schema)
	if err != nil {
		return nil, err
	}
	rdb, err := platform.Redis(cfg.RedisURL)
	if err != nil {
		return nil, err
	}
	s := &svc{db, cfg}
	go events.Relay(ctx, db, rdb, "checkout")
	go platform.Every(ctx, 100*time.Millisecond, "saga", s.run)

	mux := http.NewServeMux()
	mux.HandleFunc("POST /api/checkout", platform.Internal(cfg, s.create))
	mux.HandleFunc("GET /api/orders/{id}", platform.Internal(cfg, s.get))
	mux.HandleFunc("POST /api/payments/webhook", s.webhook) // authenticated by HMAC signature
	return platform.Wrap("checkout", mux), nil
}

const cols = "id,status,reason,reservation_id,user_id,idem_key,correlation_id,payment_deadline"

func (s *svc) find(ctx context.Context, where string, args ...any) (o Order, err error) {
	err = s.db.QueryRowContext(ctx, "SELECT "+cols+" FROM checkout.orders WHERE "+where, args...).
		Scan(&o.ID, &o.Status, &o.Reason, &o.ReservationID, &o.userID, &o.idem, &o.cid, &o.deadline)
	return
}

func (s *svc) create(w http.ResponseWriter, r *http.Request) {
	var in struct {
		ReservationID string `json:"reservation_id"`
	}
	key, user, ctx := r.Header.Get("Idempotency-Key"), r.Header.Get("X-User-ID"), r.Context()
	if platform.Decode(r, &in) != nil || in.ReservationID == "" || key == "" {
		platform.Fail(w, 400, "reservation_id and Idempotency-Key required")
		return
	}
	id := platform.NewID("ord")
	var o Order
	// Insert with next_attempt_at=now() and let the bounded saga runner advance CREATED orders
	// asynchronously, keeping POST /api/checkout non-blocking under multi-SKU spikes.
	err := s.db.QueryRowContext(ctx, `INSERT INTO checkout.orders(id,user_id,reservation_id,idem_key,correlation_id,payment_deadline,next_attempt_at)
		VALUES($1,$2,$3,$4,$5,now()+make_interval(secs=>$6),now()) ON CONFLICT DO NOTHING RETURNING `+cols,
		id, user, in.ReservationID, key, platform.CID(ctx), s.cfg.PaymentTimeout.Seconds()).
		Scan(&o.ID, &o.Status, &o.Reason, &o.ReservationID, &o.userID, &o.idem, &o.cid, &o.deadline)
	if err == nil {
		platform.JSON(w, 200, o)
		return
	}
	if !errors.Is(err, sql.ErrNoRows) {
		platform.Fail(w, 500, err.Error())
		return
	}
	o, err = s.find(ctx, "user_id=$1 AND (idem_key=$2 OR reservation_id=$3) ORDER BY (idem_key=$2) DESC LIMIT 1",
		user, key, in.ReservationID)
	switch {
	case err != nil:
		platform.Fail(w, 500, err.Error())
	case o.idem == key && o.ReservationID != in.ReservationID:
		platform.Fail(w, 422, "Idempotency-Key reused with a different request")
	case o.Reason == "reservation_unavailable":
		platform.Fail(w, 409, "reservation expired or not yours")
	default:
		platform.JSON(w, 200, o)
	}
}

func (s *svc) get(w http.ResponseWriter, r *http.Request) {
	o, err := s.find(r.Context(), "id=$1 AND user_id=$2", r.PathValue("id"), r.Header.Get("X-User-ID"))
	switch {
	case errors.Is(err, sql.ErrNoRows):
		platform.Fail(w, 404, "order not found")
	case err != nil:
		platform.Fail(w, 500, err.Error())
	default:
		platform.JSON(w, 200, o)
	}
}

// move is a compare-and-set on status, with the order event written in the same transaction.
func (s *svc) move(ctx context.Context, o Order, to, reason string) error {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	res, err := tx.ExecContext(ctx, `UPDATE checkout.orders SET status=$3, reason=CASE WHEN $4='' THEN reason ELSE $4 END,
		next_attempt_at=now() WHERE id=$1 AND status=$2`, o.ID, o.Status, to, reason)
	if err != nil {
		return err
	}
	if n, _ := res.RowsAffected(); n == 0 {
		return nil // someone else moved it first
	}
	if err = events.Emit(ctx, tx, "checkout", events.Orders, "order."+strings.ToLower(to), o.ID,
		map[string]string{"order_id": o.ID, "user_id": o.userID, "status": to, "reason": reason}); err != nil {
		return err
	}
	return tx.Commit()
}

func (s *svc) inventory(ctx context.Context, o Order, action string) (int, error) {
	code, err := platform.Call(ctx, s.cfg, "POST", s.cfg.InventoryURL+"/internal/reservations/"+o.ReservationID+"/"+action,
		map[string]string{"order_id": o.ID, "user_id": o.userID}, nil)
	if err == nil && code != 200 && code != 409 {
		err = fmt.Errorf("inventory %s returned %d", action, code)
	}
	return code, err
}

func (s *svc) payment(ctx context.Context, path, orderID string) error {
	code, err := platform.Call(ctx, s.cfg, "POST", s.cfg.PaymentURL+path,
		map[string]string{"order_id": orderID, "webhook_url": s.cfg.WebhookURL}, nil)
	if err == nil && code >= 300 {
		err = fmt.Errorf("payment %s returned %d", path, code)
	}
	return err
}

// advance performs the next step for an order. Every step is safe to repeat.
func (s *svc) advance(ctx context.Context, o Order) error {
	expired := time.Now().After(o.deadline)
	switch o.Status {
	case "CREATED":
		if expired {
			return s.move(ctx, o, "CANCELLING", "payment_timeout")
		}
		code, err := s.inventory(ctx, o, "hold")
		if err != nil {
			return err
		}
		if code == 409 {
			return s.move(ctx, o, "CANCELLED", "reservation_unavailable")
		}
		if err := s.payment(ctx, "/charges", o.ID); err != nil { // provider dedupes on order_id
			return err
		}
		return s.move(ctx, o, "PENDING_PAYMENT", "")
	case "PENDING_PAYMENT":
		if expired {
			return s.move(ctx, o, "CANCELLING", "payment_timeout")
		}
	case "PAID":
		code, err := s.inventory(ctx, o, "confirm")
		if err != nil {
			return err // stays PAID and is retried
		}
		if code == 409 {
			return s.move(ctx, o, "REFUNDING", "stock_unavailable")
		}
		return s.move(ctx, o, "CONFIRMED", "")
	case "CANCELLING":
		if _, err := s.inventory(ctx, o, "release"); err != nil {
			return err
		}
		return s.move(ctx, o, "CANCELLED", "")
	case "REFUNDING":
		if _, err := s.inventory(ctx, o, "release"); err != nil {
			return err
		}
		if err := s.payment(ctx, "/refunds", o.ID); err != nil {
			return err
		}
		return s.move(ctx, o, "REFUNDED", "")
	}
	return nil
}

// run claims due orders (SKIP LOCKED lets replicas share the work) and advances them.
func (s *svc) run(ctx context.Context) error {
	rows, err := s.db.QueryContext(ctx, `UPDATE checkout.orders SET next_attempt_at=now()+interval '2 seconds' WHERE id IN (
		SELECT id FROM checkout.orders WHERE status NOT IN ('CONFIRMED','CANCELLED','REFUNDED') AND next_attempt_at<=now()
		  AND (status<>'PENDING_PAYMENT' OR payment_deadline<now())
		ORDER BY next_attempt_at LIMIT 500 FOR UPDATE SKIP LOCKED) RETURNING `+cols)
	if err != nil {
		return err
	}
	var due []Order
	for rows.Next() {
		var o Order
		if err := rows.Scan(&o.ID, &o.Status, &o.Reason, &o.ReservationID, &o.userID, &o.idem, &o.cid, &o.deadline); err != nil {
			return err
		}
		due = append(due, o)
	}
	var wg sync.WaitGroup
	work := make(chan Order)
	for range 64 { // bounded concurrency: steps are independent and idempotent
		wg.Add(1)
		go func() {
			defer wg.Done()
			for o := range work {
				c := platform.WithCID(ctx, o.cid)
				if err := s.advance(c, o); err != nil {
					platform.Log(c).Error("saga step failed", "order_id", o.ID, "status", o.Status, "err", err.Error())
				}
			}
		}()
	}
	for _, o := range due {
		work <- o
	}
	close(work)
	wg.Wait()
	return rows.Err()
}

// Sign builds the X-Signature header value.
func Sign(secret string, t int64, body []byte) string {
	return fmt.Sprintf("t=%d,v1=%s", t, platform.HMACHex(secret, fmt.Sprintf("%d.%s", t, body)))
}

func validSignature(secret, header string, body []byte, now time.Time) bool {
	var t int64
	var v1 string
	for _, p := range strings.Split(header, ",") {
		k, v, _ := strings.Cut(strings.TrimSpace(p), "=")
		switch k {
		case "t":
			t, _ = strconv.ParseInt(v, 10, 64)
		case "v1":
			v1 = v
		}
	}
	if d := now.Unix() - t; d > 300 || d < -300 { // replay window
		return false
	}
	_, want, _ := strings.Cut(Sign(secret, t, body), "v1=")
	return hmac.Equal([]byte(v1), []byte(want))
}

// The brief does not define the body, so accept flat and {type, data:{...}} shapes.
type hook struct {
	EventID string `json:"event_id"`
	ID      string `json:"id"`
	OrderID string `json:"order_id"`
	Status  string `json:"status"`
	Type    string `json:"type"`
	Data    *hook  `json:"data"`
}

func (s *svc) webhook(w http.ResponseWriter, r *http.Request) {
	body, err := io.ReadAll(io.LimitReader(r.Body, 1<<20))
	if err != nil || !validSignature(s.cfg.WebhookSecret, r.Header.Get("X-Signature"), body, time.Now()) {
		platform.Fail(w, 401, "bad signature")
		return
	}
	var h hook
	if json.Unmarshal(body, &h) != nil {
		platform.Fail(w, 400, "bad body")
		return
	}
	event, order, state := h.EventID, h.OrderID, h.Status+" "+h.Type
	if event == "" {
		event = h.ID
	}
	if h.Data != nil {
		if order == "" {
			order = h.Data.OrderID
		}
		state += " " + h.Data.Status
	}
	if event == "" {
		sum := sha256.Sum256(body)
		event = hex.EncodeToString(sum[:])
	}
	state = strings.ToLower(state)
	ok := strings.Contains(state, "succe") || strings.Contains(state, "paid")
	if !ok && !strings.Contains(state, "fail") {
		platform.Fail(w, 400, "unknown payment status")
		return
	}
	if err := s.apply(r.Context(), event, order, ok); errors.Is(err, sql.ErrNoRows) {
		platform.Fail(w, 404, "order not found")
		return
	} else if err != nil {
		platform.Fail(w, 500, err.Error())
		return
	}
	platform.JSON(w, 200, map[string]bool{"received": true})
}

// apply records the event ID and the transition atomically, so redelivery is harmless.
func (s *svc) apply(ctx context.Context, event, orderID string, ok bool) error {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	var status, cid string
	if err = tx.QueryRowContext(ctx, "SELECT status,correlation_id FROM checkout.orders WHERE id=$1 FOR UPDATE", orderID).
		Scan(&status, &cid); err != nil {
		return err
	}
	res, err := tx.ExecContext(ctx, "INSERT INTO checkout.webhook_seen VALUES($1) ON CONFLICT DO NOTHING", event)
	if err != nil {
		return err
	}
	if n, _ := res.RowsAffected(); n == 0 {
		return tx.Commit()
	}
	to, reason := "", ""
	switch {
	case (status == "CREATED" || status == "PENDING_PAYMENT") && ok:
		to = "PAID"
	case status == "CREATED" || status == "PENDING_PAYMENT":
		to, reason = "CANCELLING", "payment_failed"
	case (status == "CANCELLING" || status == "CANCELLED") && ok:
		to, reason = "REFUNDING", "late_payment"
	}
	if to != "" {
		if _, err = tx.ExecContext(ctx, `UPDATE checkout.orders SET status=$2, reason=$3, next_attempt_at=now() WHERE id=$1`,
			orderID, to, reason); err != nil {
			return err
		}
		if err = events.Emit(platform.WithCID(ctx, cid), tx, "checkout", events.Orders, "order."+strings.ToLower(to), orderID,
			map[string]string{"order_id": orderID, "status": to, "reason": reason}); err != nil {
			return err
		}
	}
	return tx.Commit()
}
