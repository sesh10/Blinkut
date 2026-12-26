// Command blinkut runs one service: blinkut <gateway|catalog|inventory|checkout|payment|notifier|replay|dlq-replay>.
package main

import (
	"context"
	"log"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"blinkut/internal/catalog"
	"blinkut/internal/checkout"
	"blinkut/internal/events"
	"blinkut/internal/gateway"
	"blinkut/internal/inventory"
	"blinkut/internal/notify"
	"blinkut/internal/payment"
	"blinkut/internal/platform"
)

type service struct {
	port string
	new  func(context.Context, platform.Config) (http.Handler, error)
}

var services = map[string]service{
	"gateway": {"8080", gateway.New}, "catalog": {"8081", catalog.New}, "inventory": {"8082", inventory.New},
	"checkout": {"8083", checkout.New}, "payment": {"8084", payment.New}, "notifier": {"8085", notify.New},
}

func main() {
	if len(os.Args) != 2 {
		log.Fatal("usage: blinkut <service|replay|dlq-replay>")
	}
	name, cfg := os.Args[1], platform.Load()
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if name == "replay" || name == "dlq-replay" {
		rdb, err := platform.Redis(cfg.RedisURL)
		if err != nil {
			log.Fatal(err)
		}
		f := catalog.Replay
		if name == "dlq-replay" {
			f = events.ReplayDLQ
		}
		n, err := f(ctx, rdb)
		log.Printf("replayed %d events, err=%v", n, err)
		return
	}
	s, ok := services[name]
	if !ok {
		log.Fatalf("unknown service %q", name)
	}
	platform.InitLog(name)
	h, err := s.new(ctx, cfg)
	if err != nil {
		log.Fatal(err)
	}
	port := s.port
	if p := os.Getenv("PORT"); p != "" {
		port = p
	}
	srv := &http.Server{Addr: ":" + port, Handler: h, ReadHeaderTimeout: 5 * time.Second}
	go func() {
		<-ctx.Done()
		c, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		srv.Shutdown(c)
	}()
	if err := srv.ListenAndServe(); err != http.ErrServerClosed {
		log.Fatal(err)
	}
}
