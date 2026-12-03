// Package server is the Haystack app: the API gateway and orchestrator that
// sits between NGINX and the directory, the two Redis caches and the stores.
//
//	POST   /photos                 PNG -> full + thumb WebP -> both stores -> directory   (201 {"id"})
//	GET    /photos/{id}?size=      cache1 -> singleflight -> directory -> store failover  (200 image/webp)
//	DELETE /photos/{id}            directory tombstone -> stores -> cache invalidation    (204)
//	GET    /healthz                200 when the directory and at least one store answer
//	GET    /metrics                Prometheus text (cache hits/misses, latency, disk ops)
//	POST   /admin/compact/{vid}    ask every replica of a volume to compact (D5)
//
// See docs/arch.md for the decisions (D1..D11) this file implements.
package server

import (
	"context"
	"crypto/rand"
	"encoding/binary"
	"encoding/json"
	"errors"
	"io"
	"log"
	"mime"
	"net/http"
	"strconv"
	"sync"
	"time"

	"haystack/app/cache"
	"haystack/app/directory"
	"haystack/app/flight"
	"haystack/app/imaging"
	"haystack/app/metrics"
	"haystack/app/storeclient"
)

// Limits.
const (
	MaxUploadBytes = 32 << 20
	maxVolumeTries = 3 // volumes tried when stores report "full"
)

var (
	errNotFound    = errors.New("photo not found")
	errUnavailable = errors.New("photo temporarily unavailable")
)

// Config wires the app to its dependencies.
type Config struct {
	Dir       directory.Directory
	Photos    *cache.Photos // cache1
	Meta      *cache.Meta   // dir_cache
	Stores    *storeclient.Client
	StoreURLs []string // every store, used by /healthz and /metrics
	Metrics   *metrics.Registry
}

// Server implements http.Handler.
type Server struct {
	cfg Config
	m   *metrics.Registry
	mux *http.ServeMux
	sf  flight.Group

	totMu   sync.Mutex
	totAt   time.Time
	totVals map[string]metrics.StoreSeries
}

// New builds the app handler.
func New(cfg Config) *Server {
	if cfg.Metrics == nil {
		cfg.Metrics = metrics.New()
	}
	s := &Server{cfg: cfg, m: cfg.Metrics, mux: http.NewServeMux(), totVals: map[string]metrics.StoreSeries{}}
	s.mux.HandleFunc("POST /photos", s.handleUpload)
	s.mux.HandleFunc("GET /photos/{id}", s.handleGet)
	s.mux.HandleFunc("DELETE /photos/{id}", s.handleDelete)
	s.mux.HandleFunc("GET /healthz", s.handleHealth)
	s.mux.HandleFunc("GET /metrics", s.handleMetrics)
	s.mux.HandleFunc("POST /admin/compact/{vid}", s.handleCompact)
	return s
}

func (s *Server) ServeHTTP(w http.ResponseWriter, r *http.Request) { s.mux.ServeHTTP(w, r) }

// detached returns a context that outlives the client's request (so a
// coalesced fetch is not cancelled because its first caller went away).
func detached(d time.Duration) (context.Context, context.CancelFunc) {
	return context.WithTimeout(context.Background(), d)
}

// parseID accepts only decimal uint64 ids (D11): anything else is an unknown photo.
func parseID(s string) (uint64, bool) {
	id, err := strconv.ParseUint(s, 10, 64)
	return id, err == nil
}

func jsonError(w http.ResponseWriter, code int, msg string) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	json.NewEncoder(w).Encode(map[string]string{"error": msg})
}

// ---------------------------------------------------------------- directory

// photo resolves a photo through dir_cache, then PostgreSQL (best-effort backfill).
func (s *Server) photo(ctx context.Context, id uint64) (directory.Photo, error) {
	if p, err := s.cfg.Meta.GetPhoto(ctx, id); err == nil {
		s.m.DirCacheHits.Add(1)
		return p, nil
	}
	s.m.DirCacheMisses.Add(1)
	p, err := s.cfg.Dir.GetPhoto(ctx, id)
	if err != nil {
		return p, err
	}
	_ = s.cfg.Meta.SetPhoto(ctx, p)
	return p, nil
}

func (s *Server) volume(ctx context.Context, vid uint64) (directory.Volume, error) {
	if v, err := s.cfg.Meta.GetVolume(ctx, vid); err == nil {
		return v, nil
	}
	v, err := s.cfg.Dir.GetVolume(ctx, vid)
	if err != nil {
		return v, err
	}
	_ = s.cfg.Meta.SetVolume(ctx, v)
	return v, nil
}

// ---------------------------------------------------------------- upload

func randomIDs() (id uint64, cookie uint32) {
	var b [12]byte
	if _, err := rand.Read(b[:]); err != nil {
		panic(err)
	}
	id = binary.BigEndian.Uint64(b[:8]) & (1<<63 - 1) // fits PostgreSQL BIGINT
	if id == 0 {
		id = 1
	}
	return id, binary.BigEndian.Uint32(b[8:])
}

// replicate writes both variants to every replica of vol in parallel.
func (s *Server) replicate(ctx context.Context, vol directory.Volume, id uint64, cookie uint32, v imaging.Variants) (acked, failed []string, full bool) {
	type res struct {
		store string
		err   error
	}
	out := make(chan res, len(vol.Replicas))
	for _, st := range vol.Replicas {
		go func(st string) {
			out <- res{st, s.cfg.Stores.Put(ctx, st, vol.ID, id, cookie, v.Full, v.Thumb)}
		}(st)
	}
	for range vol.Replicas {
		r := <-out
		switch {
		case r.err == nil:
			acked = append(acked, r.store)
		case errors.Is(r.err, storeclient.ErrVolumeFull):
			full = true
			failed = append(failed, r.store)
		default:
			failed = append(failed, r.store)
		}
	}
	return
}

func (s *Server) handleUpload(w http.ResponseWriter, r *http.Request) {
	mt, _, _ := mime.ParseMediaType(r.Header.Get("Content-Type"))
	if mt != "image/png" {
		jsonError(w, http.StatusUnsupportedMediaType, "Content-Type must be image/png")
		return
	}
	body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, MaxUploadBytes))
	if err != nil {
		jsonError(w, http.StatusRequestEntityTooLarge, "upload too large or unreadable")
		return
	}
	variants, err := imaging.Transcode(body) // full + thumb WebP, thumb strictly smaller
	if err != nil {
		jsonError(w, http.StatusBadRequest, "not a valid PNG: "+err.Error())
		return
	}

	ctx, cancel := detached(15 * time.Second)
	defer cancel()
	id, cookie := randomIDs()

	for try := 0; try < maxVolumeTries; try++ {
		vol, err := s.cfg.Dir.WritableVolume(ctx)
		if errors.Is(err, directory.ErrNoWritableVolume) {
			jsonError(w, http.StatusInsufficientStorage, "no writable volume")
			return
		}
		if err != nil {
			jsonError(w, http.StatusServiceUnavailable, "directory unavailable")
			return
		}
		acked, failed, full := s.replicate(ctx, vol, id, cookie, variants)
		if full { // D7: a store said the volume is full -> read-only, use the next one
			_ = s.cfg.Dir.MarkVolumeReadOnly(ctx, vol.ID)
			_ = s.cfg.Meta.DelVolume(ctx, vol.ID)
			s.cleanup(ctx, acked, vol.ID, id)
			continue
		}
		if len(acked) == 0 { // D2: W >= 1
			jsonError(w, http.StatusServiceUnavailable, "no store accepted the photo")
			return
		}
		// Metadata commit AFTER the stores (no dangling rows). The repair rows are
		// written after the commit on purpose: the worker must never see a repair
		// for a photo whose row is not there yet.
		if err := s.cfg.Dir.InsertPhoto(ctx, directory.Photo{ID: id, VolumeID: vol.ID, Cookie: cookie}); err != nil {
			s.cleanup(ctx, acked, vol.ID, id) // do not leave needles the directory does not know
			jsonError(w, http.StatusServiceUnavailable, "directory unavailable")
			return
		}
		for _, st := range failed {
			if err := s.cfg.Dir.AddRepair(ctx, directory.Repair{PhotoID: id, VolumeID: vol.ID, Store: st, Op: directory.OpPut}); err != nil {
				log.Printf("upload %d: could not queue repair for %s: %v (read-repair will cover it)", id, st, err)
			}
		}
		s.m.Uploads.Add(1)
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusCreated)
		json.NewEncoder(w).Encode(map[string]string{"id": strconv.FormatUint(id, 10)})
		return
	}
	jsonError(w, http.StatusInsufficientStorage, "volumes are full")
}

func (s *Server) cleanup(ctx context.Context, stores []string, vid, id uint64) {
	for _, st := range stores {
		_ = s.cfg.Stores.Delete(ctx, st, vid, id)
	}
}

// ---------------------------------------------------------------- read

func (s *Server) handleGet(w http.ResponseWriter, r *http.Request) {
	start := time.Now()
	status := http.StatusServiceUnavailable
	defer func() { s.m.ObserveRead(status, time.Since(start)) }()

	id, ok := parseID(r.PathValue("id"))
	if !ok {
		status = http.StatusNotFound
		jsonError(w, status, "not found")
		return
	}
	size := r.URL.Query().Get("size")
	if size == "" {
		size = "full"
	}
	if size != "full" && size != "thumb" {
		status = http.StatusBadRequest
		jsonError(w, status, "size must be full or thumb")
		return
	}

	// 1. photo cache (cache1): a hit costs no directory call and no disk I/O.
	data, err := s.cfg.Photos.Get(r.Context(), id, size)
	if err == nil {
		s.m.CacheHits.Add(1)
		status = http.StatusOK
		writeImage(w, data, "HIT")
		return
	}
	if !errors.Is(err, cache.ErrMiss) {
		s.m.CacheErrors.Add(1) // Redis down: just a slower read, never a failed one
	}
	s.m.CacheMisses.Add(1)

	// 2. coalesce concurrent cold reads of the same photo into one store fetch.
	v, err, _ := s.sf.Do("photo:"+strconv.FormatUint(id, 10)+":"+size, func() (any, error) {
		ctx, cancel := detached(5 * time.Second)
		defer cancel()
		return s.fetch(ctx, id, size)
	})
	switch {
	case err == nil:
		status = http.StatusOK
		writeImage(w, v.([]byte), "MISS")
	case errors.Is(err, errNotFound):
		status = http.StatusNotFound
		jsonError(w, status, "not found")
	default:
		status = http.StatusServiceUnavailable
		jsonError(w, status, "temporarily unavailable")
	}
}

func writeImage(w http.ResponseWriter, data []byte, cacheState string) {
	w.Header().Set("Content-Type", imaging.ContentType)
	w.Header().Set("Content-Length", strconv.Itoa(len(data)))
	w.Header().Set("X-Cache", cacheState)
	w.Write(data)
}

// fetch resolves the photo in the directory, reads it from a replica (with
// fail-over) and backfills cache1.
func (s *Server) fetch(ctx context.Context, id uint64, size string) ([]byte, error) {
	p, err := s.photo(ctx, id)
	if errors.Is(err, directory.ErrNotFound) {
		return nil, errNotFound
	}
	if err != nil {
		return nil, errUnavailable
	}
	if p.Deleted {
		return nil, errNotFound
	}
	vol, err := s.volume(ctx, p.VolumeID)
	if err != nil {
		return nil, errUnavailable
	}

	var missing []string // replicas that answered 404 for a photo the directory says is live
	for _, st := range s.cfg.Stores.Order(ctx, vol.Replicas) {
		data, err := s.cfg.Stores.Get(ctx, st, p.VolumeID, id, size, p.Cookie)
		if err == nil {
			s.m.StoreFetches.Add(1)
			for _, m := range missing { // read-repair: the stale replica gets the photo back
				s.scheduleRepair(ctx, p, m)
			}
			// 3. backfill cache1 unless a concurrent DELETE won (D4, atomic in Redis).
			_, _ = s.cfg.Photos.SetUnlessDeleted(ctx, id, size, data)
			return data, nil
		}
		s.m.Failovers.Add(1)
		if errors.Is(err, storeclient.ErrNotFound) {
			missing = append(missing, st)
		}
	}
	if len(missing) > 0 {
		// Every reachable replica says "no". Ask PostgreSQL directly (not the cache):
		// if the photo was deleted meanwhile, a stale dir_cache row must not turn a 404 into a 503.
		if cur, err := s.cfg.Dir.GetPhoto(ctx, id); errors.Is(err, directory.ErrNotFound) || (err == nil && cur.Deleted) {
			_ = s.cfg.Meta.DelPhoto(ctx, id)
			return nil, errNotFound
		}
	}
	return nil, errUnavailable
}

func (s *Server) scheduleRepair(ctx context.Context, p directory.Photo, store string) {
	if err := s.cfg.Dir.AddRepair(ctx, directory.Repair{PhotoID: p.ID, VolumeID: p.VolumeID, Store: store, Op: directory.OpPut}); err == nil {
		s.m.ReadRepairs.Add(1)
	}
}

// ---------------------------------------------------------------- delete

func (s *Server) handleDelete(w http.ResponseWriter, r *http.Request) {
	id, ok := parseID(r.PathValue("id"))
	if !ok {
		jsonError(w, http.StatusNotFound, "not found")
		return
	}
	ctx, cancel := detached(10 * time.Second)
	defer cancel()

	// 1. directory tombstone: from now on every read that reaches the directory says 404 (D8).
	p, err := s.cfg.Dir.MarkDeleted(ctx, id)
	if errors.Is(err, directory.ErrNotFound) {
		jsonError(w, http.StatusNotFound, "not found")
		return
	}
	if err != nil {
		jsonError(w, http.StatusServiceUnavailable, "directory unavailable")
		return
	}
	vol, err := s.volume(ctx, p.VolumeID)
	if err != nil {
		// The photo is already deleted for readers; queue the store work for every
		// known store so the bytes are reclaimed later.
		for _, st := range s.cfg.StoreURLs {
			_ = s.cfg.Dir.AddRepair(ctx, directory.Repair{PhotoID: id, VolumeID: p.VolumeID, Store: st, Op: directory.OpDelete})
		}
		s.afterDelete(ctx, id)
		w.WriteHeader(http.StatusNoContent)
		return
	}

	// 2. store tombstones in parallel (W >= 1, D2): a replica we cannot reach gets a repair row.
	var wg sync.WaitGroup
	for _, st := range vol.Replicas {
		wg.Add(1)
		go func(st string) {
			defer wg.Done()
			if err := s.cfg.Stores.Delete(ctx, st, p.VolumeID, id); err != nil {
				_ = s.cfg.Dir.AddRepair(ctx, directory.Repair{PhotoID: id, VolumeID: p.VolumeID, Store: st, Op: directory.OpDelete})
			}
		}(st)
	}
	wg.Wait()

	// 3. caches (best effort; TTLs bound any staleness if a Redis is down) (D4).
	s.afterDelete(ctx, id)
	w.WriteHeader(http.StatusNoContent)
}

func (s *Server) afterDelete(ctx context.Context, id uint64) {
	if err := s.cfg.Photos.Invalidate(ctx, id); err != nil { // del:{id} + both photo keys, atomically
		log.Printf("delete %d: cache1 invalidate: %v", id, err)
	}
	_ = s.cfg.Meta.DelPhoto(ctx, id)
	s.m.Deletes.Add(1)
}

// ---------------------------------------------------------------- health, metrics, admin

func (s *Server) handleHealth(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := context.WithTimeout(r.Context(), time.Second)
	defer cancel()
	if err := s.cfg.Dir.Ping(ctx); err != nil {
		http.Error(w, "directory unavailable", http.StatusServiceUnavailable)
		return
	}
	res := make(chan bool, len(s.cfg.StoreURLs))
	for _, st := range s.cfg.StoreURLs {
		go func(st string) { res <- s.cfg.Stores.Healthy(ctx, st) }(st)
	}
	healthy := false
	for range s.cfg.StoreURLs {
		if <-res {
			healthy = true
		}
	}
	if !healthy {
		http.Error(w, "no store ready", http.StatusServiceUnavailable)
		return
	}
	io.WriteString(w, "ok\n")
}

// storeSeries scrapes the stores at most once a second; stores whose breaker
// is open are not contacted (their last values are kept).
func (s *Server) storeSeries(ctx context.Context) []metrics.StoreSeries {
	s.totMu.Lock()
	defer s.totMu.Unlock()
	if time.Since(s.totAt) > time.Second {
		var wg sync.WaitGroup
		var mu sync.Mutex
		for _, st := range s.cfg.StoreURLs {
			if s.cfg.Stores.Down(st) {
				ss := s.totVals[st]
				ss.Store, ss.Up = st, false
				s.totVals[st] = ss
				continue
			}
			wg.Add(1)
			go func(st string) {
				defer wg.Done()
				reads, disk, err := s.cfg.Stores.Totals(ctx, st)
				mu.Lock()
				defer mu.Unlock()
				ss := s.totVals[st]
				ss.Store, ss.Up = st, err == nil
				if err == nil {
					ss.Reads, ss.DiskOps = reads, disk
				}
				s.totVals[st] = ss
			}(st)
		}
		wg.Wait()
		s.totAt = time.Now()
	}
	out := make([]metrics.StoreSeries, 0, len(s.cfg.StoreURLs))
	for _, st := range s.cfg.StoreURLs {
		ss := s.totVals[st]
		ss.Store = st
		out = append(out, ss)
	}
	return out
}

func (s *Server) handleMetrics(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "text/plain; version=0.0.4")
	s.m.Write(w, s.storeSeries(r.Context()))
}

// handleCompact asks every replica of a volume to compact (D5). With
// ?orphans=drop it also sends the directory's live ids so the stores drop
// needles the directory does not know about (only do that while no uploads are
// running: an upload that is mid-flight has its needles on the stores before
// its directory row exists).
func (s *Server) handleCompact(w http.ResponseWriter, r *http.Request) {
	vid, err := strconv.ParseUint(r.PathValue("vid"), 10, 64)
	if err != nil {
		jsonError(w, http.StatusBadRequest, "bad volume id")
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), 5*time.Minute)
	defer cancel()
	vol, err := s.cfg.Dir.GetVolume(ctx, vid)
	if errors.Is(err, directory.ErrNotFound) {
		jsonError(w, http.StatusNotFound, "no such volume")
		return
	}
	if err != nil {
		jsonError(w, http.StatusServiceUnavailable, "directory unavailable")
		return
	}
	drop := r.URL.Query().Get("orphans") == "drop"
	var live []uint64
	if drop {
		if live, err = s.cfg.Dir.LiveIDs(ctx, vid); err != nil {
			jsonError(w, http.StatusServiceUnavailable, "directory unavailable")
			return
		}
	}
	out := map[string]json.RawMessage{}
	for _, st := range vol.Replicas {
		res, err := s.cfg.Stores.Compact(ctx, st, vid, live, drop)
		if err != nil {
			b, _ := json.Marshal(map[string]string{"error": err.Error()})
			out[st] = b
			continue
		}
		out[st] = res
	}
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(out)
}
