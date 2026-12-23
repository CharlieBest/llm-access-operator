// Command gateway serves the model API to applications.
package main

import (
	"context"
	"errors"
	"flag"
	"log"
	"net/http"
	"os/signal"
	"syscall"
	"time"

	"github.com/CharlieBest/llm-access-operator/internal/gateway"
)

func main() {
	config := flag.String("config", "/etc/llm-gateway/config.json", "file written by the operator")
	addr := flag.String("listen", ":8080", "public API")
	admin := flag.String("admin", ":9090", "usage and metrics, for the operator and Prometheus only")
	flag.Parse()
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	g := gateway.New()
	go g.Watch(ctx, *config, 2*time.Second)
	api := &http.Server{Addr: *addr, Handler: g.Handler(), ReadHeaderTimeout: 10 * time.Second}
	adm := &http.Server{Addr: *admin, Handler: g.Admin(), ReadHeaderTimeout: 10 * time.Second}
	fail := make(chan error, 2)
	for _, s := range []*http.Server{api, adm} {
		go func() {
			if err := s.ListenAndServe(); !errors.Is(err, http.ErrServerClosed) {
				fail <- err
			}
		}()
	}
	select {
	case err := <-fail:
		log.Fatal(err)
	case <-ctx.Done():
	}
	// Finish running requests first, then keep the admin port up for one more poll, so the
	// operator records the last of the spend before this process disappears.
	t, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	_ = api.Shutdown(t)
	time.Sleep(20 * time.Second)
	_ = adm.Shutdown(t)
}
