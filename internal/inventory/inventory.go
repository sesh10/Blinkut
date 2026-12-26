// Package inventory is the source of truth for stock per store and product.
// Invariant: available + held + confirmed = initial, and available >= 0.
package inventory

import (
	"context"
	"database/sql"
	"errors"
	"log/slog"
	"net/http"
	"os"
	"strconv"
	"strings"
	"sync"
	"time"

	"blinkut/internal/events"
	"blinkut/internal/platform"
)

var schema = `CREATE SCHEMA IF NOT EXISTS inventory;
CREATE TABLE IF NOT EXISTS inventory.stock(
  store_id TEXT, product_id TEXT, initial INT NOT NULL, available INT NOT NULL CHECK (available >= 0),
  version BIGINT NOT NULL DEFAULT 1, PRIMARY KEY(store_id, product_id));
CREATE TABLE IF NOT EXISTS inventory.reservation(
  id TEXT PRIMARY KEY, store_id TEXT NOT NULL, product_id TEXT NOT NULL, user_id TEXT NOT NULL,
  qty INT NOT NULL CHECK (qty > 0), status TEXT NOT NULL, order_id TEXT, expires_at TIMESTAMPTZ NOT NULL);
CREATE INDEX IF NOT EXISTS reservation_expiry ON inventory.reservation(expires_at) WHERE status='HELD';
` + events.Table("inventory")

type StockChanged struct {
	StoreID   string `json:"store_id"`
	ProductID string `json:"product_id"`
	Available int    `json:"available"`
	Version   int64  `json:"version"`
	Reason    string `json:"reason"`
}

type svc struct {
	db   *sql.DB // default pool: durable commits (confirm, release, setup)
	fast *sql.DB // reserve pool; same as db unless RESERVE_ASYNC_COMMIT=true
	cfg  platform.Config
}

// asyncPool opens a pool whose commits do not wait for the WAL flush. Transactions stay atomic: after a
// crash the last few hundred ms of reservations vanish together with their stock decrements, so stock is
// never oversold; holders get a clean 409 at checkout. Confirm, release and setup keep durable commits.
func asyncPool(url string) (*sql.DB, error) {
	sep := "?"
	if strings.Contains(url, "?") {
		sep = "&"
	}
	db, err := sql.Open("postgres", url+sep+"synchronous_commit=off")
	if err == nil {
		n := 50
		if v, e := strconv.Atoi(os.Getenv("DB_CONNS")); e == nil {
			n = v
		}
		db.SetMaxOpenConns(n)
		db.SetMaxIdleConns(n)
	}
	return db, err
}

func emit(ctx context.Context, tx *sql.Tx, e StockChanged) error {
	return events.Emit(ctx, tx, "inventory", events.Inventory, "stock.changed", e.StoreID+":"+e.ProductID, e)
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
	s := &svc{db, db, cfg}
	slog.Info("inventory started", "per_sku", cfg.PerSKU, "gate_wait_ms", cfg.GateWait.Milliseconds(),
		"async_reserve", cfg.AsyncReserve, "reservation_ttl_s", cfg.ReservationTTL.Seconds())
	if cfg.AsyncReserve {
		if s.fast, err = asyncPool(cfg.DatabaseURL); err != nil {
			return nil, err
		}
	}
	go events.Relay(ctx, db, rdb, "inventory")
	go platform.Every(ctx, time.Second, "expire-reservations", s.expire)

	mux := http.NewServeMux()
	mux.HandleFunc("POST /internal/reservations", platform.Internal(cfg, s.reserve))
	mux.HandleFunc("POST /internal/reservations/{id}/{action}", platform.Internal(cfg, s.transition))
	mux.HandleFunc("POST /internal/setup", platform.Internal(cfg, s.setup))
	mux.HandleFunc("GET /internal/stock", platform.Internal(cfg, s.audit))
	return platform.Wrap("inventory", mux), nil
}

type req struct {
	StoreID   string `json:"store_id"`
	ProductID string `json:"product_id"`
	Qty       int    `json:"qty"`
	UserID    string `json:"user_id"`
	OrderID   string `json:"order_id"`
	Stock     int    `json:"stock"`
}

var errConflict = errors.New("conflict")

func (s *svc) tx(ctx context.Context, fn func(*sql.Tx) error) error {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if err := fn(tx); err != nil {
		return err
	}
	return tx.Commit()
}

func reply(w http.ResponseWriter, code int, v any, err error, conflict string) {
	switch {
	case errors.Is(err, errConflict):
		platform.Fail(w, 409, conflict)
	case err != nil:
		platform.Fail(w, 500, err.Error())
	default:
		platform.JSON(w, code, v)
	}
}

var skuGates sync.Map // "store:product" -> chan struct{}

// gate bounds concurrent reserve writers per SKU. Every extra transaction on one hot row only queues on the
// row lock inside Postgres, where waking waiters and re-checking the row costs far more CPU than the update.
// Queueing here is nearly free and keeps database connections available for hold, confirm and release.
func gate(limit int, key string) chan struct{} {
	if g, ok := skuGates.Load(key); ok {
		return g.(chan struct{})
	}
	g, _ := skuGates.LoadOrStore(key, make(chan struct{}, limit))
	return g.(chan struct{})
}

func (s *svc) reserve(w http.ResponseWriter, r *http.Request) {
	var in req
	if platform.Decode(r, &in) != nil || in.Qty <= 0 || in.Qty > 10 || in.StoreID == "" || in.ProductID == "" {
		platform.Fail(w, 400, "store_id, product_id and qty (1-10) required")
		return
	}
	ctx := r.Context()
	if n := s.cfg.PerSKU; n > 0 {
		g := gate(n, in.StoreID+":"+in.ProductID)
		select {
		case g <- struct{}{}:
			defer func() { <-g }()
		case <-time.After(s.cfg.GateWait):
			w.Header().Set("Retry-After", "1")
			platform.Fail(w, 429, "hot product busy")
			return
		case <-ctx.Done():
			return
		}
	}
	id := platform.NewID("res")
	// One statement, one implicit transaction: decrement, reservation and outbox event commit together,
	// and the row lock is held for a single round trip plus the commit.
	var n int
	err := s.fast.QueryRowContext(ctx, `WITH upd AS (
		UPDATE inventory.stock SET available=available-$3::int, version=version+1
		WHERE store_id=$1 AND product_id=$2 AND available>=$3::int
		RETURNING store_id, product_id, available, version),
	ins AS (
		INSERT INTO inventory.reservation(id,store_id,product_id,user_id,qty,status,expires_at)
		SELECT $4::text,$1::text,$2::text,$5::text,$3::int,'HELD',now()+make_interval(secs=>$6::float8) FROM upd RETURNING 1),
	ob AS (
		INSERT INTO inventory.outbox(stream, body)
		SELECT $7::text, jsonb_build_object('event_id',$8::text,'type','stock.changed','key',$1::text||':'||$2::text,
			'correlation_id',$9::text,'occurred_at',$10::text,
			'data',jsonb_build_object('store_id',upd.store_id,'product_id',upd.product_id,
				'available',upd.available,'version',upd.version,'reason','reserved')) FROM upd RETURNING 1)
	SELECT count(*) FROM upd`,
		in.StoreID, in.ProductID, in.Qty, id, in.UserID, s.cfg.ReservationTTL.Seconds(),
		events.Inventory, platform.NewID("evt"), platform.CID(ctx), time.Now().UTC().Format(time.RFC3339Nano)).Scan(&n)
	if err == nil && n == 0 {
		err = errConflict
	}
	if ctx.Err() != nil {
		return // the gateway gave up; nothing is listening
	}
	reply(w, 201, map[string]string{"reservation_id": id}, err, "sold out")
}

// release returns stock for a HELD reservation. It is a no-op for any other state.
func (s *svc) release(ctx context.Context, id string, onlyExpired bool) error {
	return s.tx(ctx, func(tx *sql.Tx) error {
		e := StockChanged{Reason: "released"}
		var qty int
		err := tx.QueryRowContext(ctx, `UPDATE inventory.reservation SET status='RELEASED'
			WHERE id=$1 AND status='HELD' AND (NOT $2 OR expires_at<now()) RETURNING store_id,product_id,qty`,
			id, onlyExpired).Scan(&e.StoreID, &e.ProductID, &qty)
		if errors.Is(err, sql.ErrNoRows) {
			return nil
		} else if err != nil {
			return err
		}
		if err = tx.QueryRowContext(ctx, `UPDATE inventory.stock SET available=available+$3, version=version+1
			WHERE store_id=$1 AND product_id=$2 RETURNING available,version`, e.StoreID, e.ProductID, qty).
			Scan(&e.Available, &e.Version); err != nil {
			return err
		}
		return emit(ctx, tx, e)
	})
}

func (s *svc) transition(w http.ResponseWriter, r *http.Request) {
	var in req
	if platform.Decode(r, &in) != nil {
		platform.Fail(w, 400, "bad body")
		return
	}
	ctx, id := r.Context(), r.PathValue("id")
	var res sql.Result
	var err error
	switch r.PathValue("action") {
	case "hold": // bind to an order and extend the TTL past the payment deadline
		res, err = s.db.ExecContext(ctx, `UPDATE inventory.reservation SET order_id=$3, expires_at=now()+make_interval(secs=>$4)
			WHERE id=$1 AND user_id=$2 AND status='HELD' AND expires_at>now() AND (order_id IS NULL OR order_id=$3)`,
			id, in.UserID, in.OrderID, (s.cfg.PaymentTimeout + time.Minute).Seconds())
	case "confirm": // idempotent: confirming twice for the same order succeeds
		// Also binds the order if hold never ran: the stock is still reserved for this user, so confirming is safe.
		res, err = s.db.ExecContext(ctx, `UPDATE inventory.reservation SET status='CONFIRMED', order_id=COALESCE(order_id,$2)
			WHERE id=$1 AND user_id=$3 AND (order_id IS NULL OR order_id=$2) AND status IN ('HELD','CONFIRMED')`,
			id, in.OrderID, in.UserID)
	case "release":
		reply(w, 200, map[string]bool{"ok": true}, s.release(ctx, id, false), "")
		return
	default:
		platform.Fail(w, 404, "unknown action")
		return
	}
	if err == nil {
		if n, _ := res.RowsAffected(); n == 0 {
			err = errConflict
		}
	}
	reply(w, 200, map[string]bool{"ok": true}, err, "reservation not available")
}

func (s *svc) expire(ctx context.Context) error {
	rows, err := s.db.QueryContext(ctx, "SELECT id FROM inventory.reservation WHERE status='HELD' AND expires_at<now() LIMIT 500")
	if err != nil {
		return err
	}
	var ids []string
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			return err
		}
		ids = append(ids, id)
	}
	for _, id := range ids {
		if err := s.release(platform.WithCID(ctx, platform.NewID("expiry")), id, true); err != nil {
			return err
		}
	}
	return rows.Err()
}

// setup (re)seeds one SKU. Old reservations become VOID so they can never return stock.
func (s *svc) setup(w http.ResponseWriter, r *http.Request) {
	var in req
	if platform.Decode(r, &in) != nil || in.StoreID == "" || in.ProductID == "" || in.Stock < 0 {
		platform.Fail(w, 400, "bad body")
		return
	}
	ctx := r.Context()
	err := s.tx(ctx, func(tx *sql.Tx) error {
		if _, err := tx.ExecContext(ctx, "UPDATE inventory.reservation SET status='VOID' WHERE store_id=$1 AND product_id=$2",
			in.StoreID, in.ProductID); err != nil {
			return err
		}
		e := StockChanged{StoreID: in.StoreID, ProductID: in.ProductID, Available: in.Stock, Reason: "seeded"}
		if err := tx.QueryRowContext(ctx, `INSERT INTO inventory.stock(store_id,product_id,initial,available) VALUES($1,$2,$3,$3)
			ON CONFLICT(store_id,product_id) DO UPDATE SET initial=$3, available=$3, version=inventory.stock.version+1
			RETURNING version`, in.StoreID, in.ProductID, in.Stock).Scan(&e.Version); err != nil {
			return err
		}
		return emit(ctx, tx, e)
	})
	reply(w, 200, map[string]bool{"ok": true}, err, "")
}

// audit reports the invariant from one consistent snapshot; used by the load test.
func (s *svc) audit(w http.ResponseWriter, r *http.Request) {
	var initial, available, held, confirmed int
	err := s.db.QueryRowContext(r.Context(), `SELECT s.initial, s.available,
		COALESCE(SUM(r.qty) FILTER (WHERE r.status='HELD'),0), COALESCE(SUM(r.qty) FILTER (WHERE r.status='CONFIRMED'),0)
		FROM inventory.stock s LEFT JOIN inventory.reservation r USING(store_id,product_id)
		WHERE s.store_id=$1 AND s.product_id=$2 GROUP BY s.initial,s.available`,
		r.URL.Query().Get("store_id"), r.URL.Query().Get("product_id")).Scan(&initial, &available, &held, &confirmed)
	reply(w, 200, map[string]int{"initial": initial, "available": available, "held": held, "confirmed": confirmed,
		"oversell": max(0, held+confirmed-initial)}, err, "")
}
