// Command app runs the Haystack API gateway (the "web tier"): it accepts the
// public HTTP API behind NGINX and orchestrates the directory, both Redis
// caches and the stores.
//
// Environment:
//
//	LISTEN           address to listen on (default :8000)
//	DATABASE_URL     PostgreSQL URL of the directory (empty = in-memory directory, for local runs only)
//	CACHE_ADDR       cache1 host:port (default cache1:6379)
//	DIRCACHE_ADDR    dir_cache host:port (default dir_cache:6379)
//	STORE_URLS       comma-separated store base URLs (default http://store1:9001,http://store2:9002)
//	REPAIR_INTERVAL  how often the repair worker runs (default 2s)
//
// `app -healthcheck` probes the local /healthz and exits 0/1 (Docker healthcheck).
package main

import (
	"context"
	"flag"
	"log"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/redis/go-redis/v9"

	"haystack/app/cache"
	"haystack/app/directory"
	"haystack/app/metrics"
	"haystack/app/repair"
	"haystack/app/server"
	"haystack/app/storeclient"
	"haystack/internal/healthcheck"
)

func main() {
	check := flag.Bool("healthcheck", false, "probe the local /healthz and exit")
	flag.Parse()

	listen := env("LISTEN", ":8000")
	if *check {
		os.Exit(healthcheck.Probe(listen))
	}
	storeURLs := split(env("STORE_URLS", "http://store1:9001,http://store2:9002"))
	interval, err := time.ParseDuration(env("REPAIR_INTERVAL", "2s"))
	if err != nil {
		log.Fatalf("REPAIR_INTERVAL: %v", err)
	}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	var dir directory.Directory
	if url := os.Getenv("DATABASE_URL"); url != "" {
		dir = connectPostgres(ctx, url)
	} else {
		log.Printf("DATABASE_URL not set: using an in-memory directory (volume 1 on %v)", storeURLs)
		dir = directory.NewMemory(directory.Volume{ID: 1, Replicas: storeURLs})
	}

	cacheTimeout := 150 * time.Millisecond
	photoRedis := redis.NewClient(cache.Options(env("CACHE_ADDR", "cache1:6379"), cacheTimeout))
	metaRedis := redis.NewClient(cache.Options(env("DIRCACHE_ADDR", "dir_cache:6379"), cacheTimeout))
	defer photoRedis.Close()
	defer metaRedis.Close()

	reg := metrics.New()
	stores := storeclient.New(storeclient.Options{})
	app := server.New(server.Config{
		Dir:       dir,
		Photos:    cache.NewPhotos(photoRedis),
		Meta:      cache.NewMeta(metaRedis),
		Stores:    stores,
		StoreURLs: storeURLs,
		Metrics:   reg,
	})

	go (&repair.Worker{Dir: dir, Stores: stores, Metrics: reg, Interval: interval}).Run(ctx)

	srv := &http.Server{
		Addr:              listen,
		Handler:           app,
		ReadHeaderTimeout: 5 * time.Second,
		IdleTimeout:       60 * time.Second,
	}
	go func() {
		log.Printf("app listening on %s, stores %v", listen, storeURLs)
		if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			log.Fatal(err)
		}
	}()

	<-ctx.Done()
	shutdown, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	srv.Shutdown(shutdown)
	log.Print("app stopped")
}

// connectPostgres retries for up to a minute: the database container may still be starting.
func connectPostgres(ctx context.Context, url string) directory.Directory {
	deadline := time.Now().Add(time.Minute)
	for {
		pg, err := directory.NewPostgres(ctx, url)
		if err == nil {
			pctx, cancel := context.WithTimeout(ctx, 2*time.Second)
			err = pg.Ping(pctx)
			cancel()
			if err == nil {
				return pg
			}
			pg.Close()
		}
		if time.Now().After(deadline) || ctx.Err() != nil {
			log.Fatalf("directory unavailable: %v", err)
		}
		log.Printf("waiting for the directory: %v", err)
		time.Sleep(time.Second)
	}
}

func split(s string) []string {
	var out []string
	for _, p := range strings.Split(s, ",") {
		if p = strings.TrimSpace(p); p != "" {
			out = append(out, strings.TrimRight(p, "/"))
		}
	}
	return out
}

func env(k, def string) string {
	if v := os.Getenv(k); v != "" {
		return v
	}
	return def
}
