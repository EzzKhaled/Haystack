// Command store runs one Haystack photo store node.
//
// Environment:
//
//	LISTEN           address to listen on (default :9001)
//	DATA_DIR         directory holding haystack_<vid>.dat/.idx (default /hay)
//	MAX_VOLUME_BYTES size at which a volume stops accepting writes (default 1 GiB)
//
// `store -healthcheck` probes the local /healthz and exits 0/1; it is the
// container healthcheck, so the image needs no curl or wget.
package main

import (
	"context"
	"flag"
	"log"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"syscall"
	"time"

	"haystack/internal/healthcheck"
	"haystack/store/server"
	"haystack/store/volume"
)

func main() {
	check := flag.Bool("healthcheck", false, "probe the local /healthz and exit")
	flag.Parse()

	listen := env("LISTEN", ":9001")
	if *check {
		os.Exit(healthcheck.Probe(listen))
	}
	dataDir := env("DATA_DIR", "/hay")
	maxSize, _ := strconv.ParseInt(env("MAX_VOLUME_BYTES", "0"), 10, 64)

	store := volume.NewStore(dataDir, maxSize)
	srv := server.New(store)
	httpSrv := &http.Server{
		Addr:              listen,
		Handler:           srv,
		ReadHeaderTimeout: 5 * time.Second,
		IdleTimeout:       60 * time.Second,
	}

	// Listen first so /healthz answers 503 during recovery instead of
	// refusing connections; flip to ready once every volume is loaded.
	go func() {
		log.Printf("store listening on %s, data dir %s", listen, dataDir)
		if err := httpSrv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			log.Fatal(err)
		}
	}()

	start := time.Now()
	if err := store.Load(); err != nil {
		log.Fatalf("recovery failed: %v", err)
	}
	srv.SetReady()
	log.Printf("recovery complete: %d volume(s) in %s, ready", len(store.Volumes()), time.Since(start))

	stop := make(chan os.Signal, 1)
	signal.Notify(stop, syscall.SIGINT, syscall.SIGTERM)
	<-stop
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	httpSrv.Shutdown(ctx)
	if err := store.Close(); err != nil {
		log.Printf("close: %v", err)
	}
	log.Print("store stopped")
}

func env(k, def string) string {
	if v := os.Getenv(k); v != "" {
		return v
	}
	return def
}
