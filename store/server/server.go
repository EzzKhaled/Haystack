// Package server exposes a store node's volumes over HTTP. Only the app
// talks to these endpoints; clients never reach a store directly.
//
//	PUT    /internal/volumes/{vid}/photos/{id}?cookie=C&full_len=N   body = full ‖ thumb
//	GET    /internal/volumes/{vid}/photos/{id}?size=full|thumb&cookie=C
//	DELETE /internal/volumes/{vid}/photos/{id}
//	POST   /internal/volumes/{vid}/compact        body = live photo ids, one per line (optional)
//	GET    /internal/volumes                       JSON volume stats
//	GET    /healthz                                200 once startup recovery is done
//	GET    /metrics                                Prometheus text
package server

import (
	"bufio"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net/http"
	"sort"
	"strconv"
	"sync/atomic"

	"haystack/store/needle"
	"haystack/store/volume"
)

// MaxUploadBytes bounds a PUT body (both variants together).
const MaxUploadBytes = 64 << 20

// Server serves one store node.
type Server struct {
	store *volume.Store
	ready atomic.Bool
	mux   *http.ServeMux

	puts, deletes, notFound, errorsTotal atomic.Uint64
}

// New returns a server for store. It reports not-ready until SetReady.
func New(store *volume.Store) *Server {
	s := &Server{store: store, mux: http.NewServeMux()}
	s.mux.HandleFunc("PUT /internal/volumes/{vid}/photos/{id}", s.handlePut)
	s.mux.HandleFunc("GET /internal/volumes/{vid}/photos/{id}", s.handleGet)
	s.mux.HandleFunc("DELETE /internal/volumes/{vid}/photos/{id}", s.handleDelete)
	s.mux.HandleFunc("POST /internal/volumes/{vid}/compact", s.handleCompact)
	s.mux.HandleFunc("GET /internal/volumes", s.handleVolumes)
	s.mux.HandleFunc("GET /healthz", s.handleHealth)
	s.mux.HandleFunc("GET /metrics", s.handleMetrics)
	return s
}

// SetReady flips /healthz to 200 (call after startup recovery).
func (s *Server) SetReady() { s.ready.Store(true) }

func (s *Server) ServeHTTP(w http.ResponseWriter, r *http.Request) { s.mux.ServeHTTP(w, r) }

func pathIDs(r *http.Request) (vid, id uint64, ok bool) {
	vid, err1 := strconv.ParseUint(r.PathValue("vid"), 10, 64)
	id, err2 := strconv.ParseUint(r.PathValue("id"), 10, 64)
	return vid, id, err1 == nil && err2 == nil
}

func parseCookie(r *http.Request) (uint32, bool) {
	c, err := strconv.ParseUint(r.URL.Query().Get("cookie"), 10, 32)
	return uint32(c), err == nil
}

// ParseSize maps the size query value to a needle AltKey.
func ParseSize(s string) (uint32, bool) {
	switch s {
	case "", "full":
		return needle.AltFull, true
	case "thumb":
		return needle.AltThumb, true
	}
	return 0, false
}

func (s *Server) handlePut(w http.ResponseWriter, r *http.Request) {
	vid, id, ok := pathIDs(r)
	cookie, okc := parseCookie(r)
	fullLen, err := strconv.Atoi(r.URL.Query().Get("full_len"))
	if !ok || !okc || err != nil || fullLen < 0 {
		http.Error(w, "bad volume id, photo id, cookie or full_len", http.StatusBadRequest)
		return
	}
	body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, MaxUploadBytes))
	if err != nil {
		http.Error(w, "read body: "+err.Error(), http.StatusBadRequest)
		return
	}
	if fullLen > len(body) {
		http.Error(w, "full_len exceeds body", http.StatusBadRequest)
		return
	}
	variants := []volume.Variant{{Alt: needle.AltFull, Data: body[:fullLen]}}
	if thumb := body[fullLen:]; len(thumb) > 0 {
		variants = append(variants, volume.Variant{Alt: needle.AltThumb, Data: thumb})
	}

	v, err := s.store.GetOrCreate(vid)
	if err != nil {
		s.fail(w, err)
		return
	}
	if err := v.Put(id, cookie, variants...); err != nil {
		if errors.Is(err, volume.ErrVolumeFull) {
			http.Error(w, err.Error(), http.StatusInsufficientStorage) // 507: app marks it read-only
			return
		}
		s.fail(w, err)
		return
	}
	s.puts.Add(1)
	w.WriteHeader(http.StatusCreated)
}

func (s *Server) handleGet(w http.ResponseWriter, r *http.Request) {
	vid, id, ok := pathIDs(r)
	cookie, okc := parseCookie(r)
	alt, oks := ParseSize(r.URL.Query().Get("size"))
	if !ok || !okc || !oks {
		http.Error(w, "bad volume id, photo id, cookie or size", http.StatusBadRequest)
		return
	}
	v, err := s.store.Get(vid)
	if err != nil {
		s.notFound.Add(1)
		http.Error(w, "volume not on this store", http.StatusNotFound)
		return
	}
	data, err := v.Get(id, alt, cookie)
	if errors.Is(err, volume.ErrNotFound) {
		s.notFound.Add(1)
		http.Error(w, "not found", http.StatusNotFound)
		return
	}
	if err != nil {
		s.fail(w, err)
		return
	}
	w.Header().Set("Content-Type", "application/octet-stream")
	w.Header().Set("Content-Length", strconv.Itoa(len(data)))
	w.Write(data)
}

func (s *Server) handleDelete(w http.ResponseWriter, r *http.Request) {
	vid, id, ok := pathIDs(r)
	if !ok {
		http.Error(w, "bad volume id or photo id", http.StatusBadRequest)
		return
	}
	v, err := s.store.Get(vid)
	if err != nil {
		http.Error(w, "volume not on this store", http.StatusNotFound)
		return
	}
	if err := v.Delete(id); errors.Is(err, volume.ErrNotFound) {
		http.Error(w, "not found", http.StatusNotFound)
		return
	} else if err != nil {
		s.fail(w, err)
		return
	}
	s.deletes.Add(1)
	w.WriteHeader(http.StatusNoContent)
}

func (s *Server) handleCompact(w http.ResponseWriter, r *http.Request) {
	vid, err := strconv.ParseUint(r.PathValue("vid"), 10, 64)
	if err != nil {
		http.Error(w, "bad volume id", http.StatusBadRequest)
		return
	}
	v, err := s.store.Get(vid)
	if err != nil {
		http.Error(w, "volume not on this store", http.StatusNotFound)
		return
	}

	// Optional body: the directory's live ids for this volume. Anything
	// else on this store is an orphan and may be dropped.
	var keep func(uint64) bool
	live := map[uint64]bool{}
	sc := bufio.NewScanner(r.Body)
	lines := 0
	for sc.Scan() {
		if t := sc.Text(); t != "" {
			id, err := strconv.ParseUint(t, 10, 64)
			if err != nil {
				http.Error(w, "bad id in body: "+t, http.StatusBadRequest)
				return
			}
			live[id] = true
			lines++
		}
	}
	if r.URL.Query().Get("orphans") == "drop" {
		keep = func(id uint64) bool { return live[id] }
	}

	res, err := v.Compact(keep)
	if err != nil {
		s.fail(w, err)
		return
	}
	log.Printf("compaction: volume %d %d -> %d bytes, kept %d, dropped %d orphans, %s",
		vid, res.SizeBefore, res.SizeAfter, res.NeedlesKept, res.NeedlesDropped, res.Duration)
	writeJSON(w, res)
}

func (s *Server) handleVolumes(w http.ResponseWriter, _ *http.Request) {
	var out []volume.Stats
	for _, v := range s.store.Volumes() {
		out = append(out, v.Stats())
	}
	sort.Slice(out, func(i, j int) bool { return out[i].ID < out[j].ID })
	writeJSON(w, out)
}

func (s *Server) handleHealth(w http.ResponseWriter, _ *http.Request) {
	if !s.ready.Load() {
		http.Error(w, "recovering", http.StatusServiceUnavailable)
		return
	}
	w.Write([]byte("ok\n"))
}

func (s *Server) handleMetrics(w http.ResponseWriter, _ *http.Request) {
	reads, diskOps := s.store.Totals()
	w.Header().Set("Content-Type", "text/plain; version=0.0.4")
	fmt.Fprintf(w, "# HELP haystack_store_reads_total Needle reads served by this store.\n# TYPE haystack_store_reads_total counter\nhaystack_store_reads_total %d\n", reads)
	fmt.Fprintf(w, "# HELP haystack_store_disk_ops_total Disk read operations issued for needle reads.\n# TYPE haystack_store_disk_ops_total counter\nhaystack_store_disk_ops_total %d\n", diskOps)
	fmt.Fprintf(w, "# TYPE haystack_store_puts_total counter\nhaystack_store_puts_total %d\n", s.puts.Load())
	fmt.Fprintf(w, "# TYPE haystack_store_deletes_total counter\nhaystack_store_deletes_total %d\n", s.deletes.Load())
	fmt.Fprintf(w, "# TYPE haystack_store_not_found_total counter\nhaystack_store_not_found_total %d\n", s.notFound.Load())
	fmt.Fprintf(w, "# TYPE haystack_store_errors_total counter\nhaystack_store_errors_total %d\n", s.errorsTotal.Load())
	fmt.Fprintf(w, "# TYPE haystack_store_volume_bytes gauge\n# TYPE haystack_store_volume_deleted_bytes gauge\n# TYPE haystack_store_volume_live_needles gauge\n")
	for _, v := range s.store.Volumes() {
		st := v.Stats()
		fmt.Fprintf(w, "haystack_store_volume_bytes{volume=\"%d\"} %d\n", st.ID, st.Size)
		fmt.Fprintf(w, "haystack_store_volume_deleted_bytes{volume=\"%d\"} %d\n", st.ID, st.DeletedBytes)
		fmt.Fprintf(w, "haystack_store_volume_live_needles{volume=\"%d\"} %d\n", st.ID, st.LiveNeedles)
	}
	ready := 0
	if s.ready.Load() {
		ready = 1
	}
	fmt.Fprintf(w, "# TYPE haystack_store_ready gauge\nhaystack_store_ready %d\n", ready)
}

func (s *Server) fail(w http.ResponseWriter, err error) {
	s.errorsTotal.Add(1)
	log.Printf("store error: %v", err)
	http.Error(w, err.Error(), http.StatusInternalServerError)
}

func writeJSON(w http.ResponseWriter, v any) {
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(v)
}
