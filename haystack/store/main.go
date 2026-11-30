package main

import (
	"encoding/json"
	"fmt"
	"io"
	"log"
	"net/http"
	"os"
	"strconv"
	"strings"
	"time"
)

func env(k, d string) string {
	if v := os.Getenv(k); v != "" {
		return v
	}
	return d
}

func main() {
	name := env("STORE_NAME", "store")
	dir := env("STORE_DIR", "/data")
	port := env("PORT", "9000")
	maxVolMB, _ := strconv.Atoi(env("MAX_VOLUME_MB", "64"))
	fsync := env("FSYNC", "true") != "false"
	ratio, _ := strconv.ParseFloat(env("COMPACT_RATIO", "0.4"), 64)
	minBytes, _ := strconv.ParseInt(env("COMPACT_MIN_BYTES", "1048576"), 10, 64)
	every, _ := time.ParseDuration(env("COMPACT_INTERVAL", "30s"))

	s, err := Open(dir, int64(maxVolMB)<<20, fsync)
	if err != nil {
		log.Fatalf("open: %v", err)
	}

	if ratio > 0 {
		go func() {
			for range time.Tick(every) {
				st := s.Stats()
				if st.TotalBytes >= minBytes && st.GarbageRatio >= ratio {
					if _, err := s.Compact(); err != nil {
						log.Printf("auto compaction failed: %v", err)
					}
				}
			}
		}()
	}

	mux := http.NewServeMux()
	mux.HandleFunc("PUT /needle/{key}", func(w http.ResponseWriter, r *http.Request) {
		key := r.PathValue("key")
		if !validKey(key) {
			http.Error(w, "bad key", 400)
			return
		}
		data, err := io.ReadAll(http.MaxBytesReader(w, r.Body, maxNeedle))
		if err != nil {
			http.Error(w, err.Error(), 400)
			return
		}
		if err := s.Put(key, data); err != nil {
			http.Error(w, err.Error(), 500)
			return
		}
		w.WriteHeader(201)
	})
	mux.HandleFunc("GET /needle/{key}", func(w http.ResponseWriter, r *http.Request) {
		data, err := s.Get(r.PathValue("key"))
		switch err {
		case nil:
			w.Header().Set("Content-Type", "application/octet-stream")
			w.Header().Set("Content-Length", strconv.Itoa(len(data)))
			w.Header().Set("X-Disk-Ops", "1")
			w.Header().Set("X-Store", name)
			w.Write(data)
		case ErrNotFound:
			http.Error(w, "not found", 404)
		default:
			http.Error(w, err.Error(), 500)
		}
	})
	mux.HandleFunc("DELETE /needle/{key}", func(w http.ResponseWriter, r *http.Request) {
		if _, err := s.Delete(r.PathValue("key")); err != nil {
			http.Error(w, err.Error(), 500)
			return
		}
		w.WriteHeader(204)
	})
	mux.HandleFunc("POST /compact", func(w http.ResponseWriter, r *http.Request) {
		n, err := s.Compact()
		if err != nil {
			http.Error(w, err.Error(), 500)
			return
		}
		json.NewEncoder(w).Encode(map[string]int64{"reclaimed_bytes": n})
	})
	mux.HandleFunc("GET /stats", func(w http.ResponseWriter, r *http.Request) {
		json.NewEncoder(w).Encode(s.Stats())
	})
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, r *http.Request) { io.WriteString(w, "ok") })
	mux.HandleFunc("GET /metrics", func(w http.ResponseWriter, r *http.Request) {
		st := s.Stats()
		var b strings.Builder
		m := func(n, typ string, v interface{}) {
			fmt.Fprintf(&b, "# TYPE %s %s\n%s{store=%q} %v\n", n, typ, n, name, v)
		}
		m("haystack_store_read_requests_total", "counter", s.Reads.Load())
		m("haystack_store_disk_reads_total", "counter", s.DiskReads.Load())
		m("haystack_store_read_misses_total", "counter", s.Misses.Load())
		m("haystack_store_writes_total", "counter", s.Writes.Load())
		m("haystack_store_deletes_total", "counter", s.Deletes.Load())
		m("haystack_store_compactions_total", "counter", s.Compactions.Load())
		m("haystack_store_reclaimed_bytes_total", "counter", s.Reclaimed.Load())
		m("haystack_store_index_keys", "gauge", st.Keys)
		m("haystack_store_volumes", "gauge", st.Volumes)
		m("haystack_store_volume_bytes", "gauge", st.TotalBytes)
		m("haystack_store_live_bytes", "gauge", st.Live)
		m("haystack_store_garbage_ratio", "gauge", st.GarbageRatio)
		m("haystack_store_rebuild_seconds", "gauge", st.RebuildSeconds)
		w.Header().Set("Content-Type", "text/plain; version=0.0.4")
		io.WriteString(w, b.String())
	})
	log.Printf("store %s listening on :%s (dir=%s, max volume %d MB, fsync=%v)", name, port, dir, maxVolMB, fsync)
	srv := &http.Server{Addr: ":" + port, Handler: mux, ReadHeaderTimeout: 5 * time.Second}
	log.Fatal(srv.ListenAndServe())
}
