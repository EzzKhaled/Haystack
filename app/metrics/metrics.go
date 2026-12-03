// Package metrics is a small Prometheus text-format registry for the app
// (no client library needed). It holds the counters and the read-latency
// histogram; the server adds the per-store series (D10) when it renders.
package metrics

import (
	"fmt"
	"io"
	"sync"
	"sync/atomic"
	"time"
)

// Buckets of the read-latency histogram, in seconds.
var Buckets = []float64{0.0005, 0.001, 0.0025, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5}

// Registry holds every counter the app exposes. The zero value is not
// usable; call New.
type Registry struct {
	CacheHits, CacheMisses, CacheErrors atomic.Uint64
	DirCacheHits, DirCacheMisses        atomic.Uint64
	Uploads, Deletes                    atomic.Uint64
	StoreFetches, Failovers             atomic.Uint64
	RepairsDone, ReadRepairs            atomic.Uint64
	PendingRepairs                      atomic.Int64 // gauge, set by the repair worker

	reads [3]atomic.Uint64 // 200, 404, other(503)

	mu      sync.Mutex
	buckets []uint64 // cumulative-free counts per bucket, last = +Inf
	sum     float64
	count   uint64
}

// New returns an empty registry.
func New() *Registry { return &Registry{buckets: make([]uint64, len(Buckets)+1)} }

// ObserveRead records one client read: its HTTP status and latency.
func (r *Registry) ObserveRead(status int, d time.Duration) {
	switch status {
	case 200:
		r.reads[0].Add(1)
	case 404:
		r.reads[1].Add(1)
	default:
		r.reads[2].Add(1)
	}
	s := d.Seconds()
	r.mu.Lock()
	r.sum += s
	r.count++
	i := 0
	for i < len(Buckets) && s > Buckets[i] {
		i++
	}
	r.buckets[i]++
	r.mu.Unlock()
}

// OKReads is the number of reads answered 200.
func (r *Registry) OKReads() uint64 { return r.reads[0].Load() }

// StoreSeries is one store's counters as scraped from its /metrics.
type StoreSeries struct {
	Store   string
	Up      bool
	Reads   float64
	DiskOps float64
}

// Write renders the registry (and the given per-store series) in the
// Prometheus text format.
func (r *Registry) Write(w io.Writer, stores []StoreSeries) {
	counter := func(name, help string, v uint64) {
		fmt.Fprintf(w, "# HELP %s %s\n# TYPE %s counter\n%s %d\n", name, help, name, name, v)
	}
	counter("haystack_cache_hits_total", "Photo reads served from cache1.", r.CacheHits.Load())
	counter("haystack_cache_misses_total", "Photo reads that missed cache1 (or could not reach it).", r.CacheMisses.Load())
	counter("haystack_cache_errors_total", "cache1 errors (treated as misses).", r.CacheErrors.Load())
	counter("haystack_dir_cache_hits_total", "Directory lookups answered by dir_cache.", r.DirCacheHits.Load())
	counter("haystack_dir_cache_misses_total", "Directory lookups that went to PostgreSQL.", r.DirCacheMisses.Load())
	counter("haystack_uploads_total", "Photos uploaded.", r.Uploads.Load())
	counter("haystack_deletes_total", "Photos deleted.", r.Deletes.Load())
	counter("haystack_store_fetches_total", "Successful photo fetches from a store.", r.StoreFetches.Load())
	counter("haystack_store_failovers_total", "Store attempts that failed and moved on to the next replica.", r.Failovers.Load())
	counter("haystack_repairs_done_total", "Pending repairs replayed by the repair worker.", r.RepairsDone.Load())
	counter("haystack_read_repairs_total", "Repairs scheduled because a replica was missing a live photo.", r.ReadRepairs.Load())
	fmt.Fprintf(w, "# HELP haystack_pending_repairs Rows waiting in pending_repairs.\n# TYPE haystack_pending_repairs gauge\nhaystack_pending_repairs %d\n", r.PendingRepairs.Load())

	fmt.Fprintf(w, "# HELP haystack_reads_total Client photo reads by HTTP status.\n# TYPE haystack_reads_total counter\n")
	fmt.Fprintf(w, "haystack_reads_total{status=\"200\"} %d\nhaystack_reads_total{status=\"404\"} %d\nhaystack_reads_total{status=\"503\"} %d\n",
		r.reads[0].Load(), r.reads[1].Load(), r.reads[2].Load())

	r.mu.Lock()
	buckets := append([]uint64(nil), r.buckets...)
	sum, count := r.sum, r.count
	r.mu.Unlock()
	fmt.Fprintf(w, "# HELP haystack_read_latency_seconds Latency of GET /photos/{id} (use histogram_quantile for p50/p99).\n# TYPE haystack_read_latency_seconds histogram\n")
	var cum uint64
	for i, b := range Buckets {
		cum += buckets[i]
		fmt.Fprintf(w, "haystack_read_latency_seconds_bucket{le=\"%g\"} %d\n", b, cum)
	}
	cum += buckets[len(Buckets)]
	fmt.Fprintf(w, "haystack_read_latency_seconds_bucket{le=\"+Inf\"} %d\nhaystack_read_latency_seconds_sum %g\nhaystack_read_latency_seconds_count %d\n", cum, sum, count)

	fmt.Fprintf(w, "# HELP haystack_store_up 1 if the store's circuit breaker is closed.\n# TYPE haystack_store_up gauge\n")
	var totalDisk float64
	for _, s := range stores {
		up := 0
		if s.Up {
			up = 1
		}
		fmt.Fprintf(w, "haystack_store_up{store=%q} %d\n", s.Store, up)
		totalDisk += s.DiskOps
	}
	fmt.Fprintf(w, "# HELP haystack_store_reads_total Needle reads served by a store (re-exported from the store, D10).\n# TYPE haystack_store_reads_total counter\n")
	for _, s := range stores {
		fmt.Fprintf(w, "haystack_store_reads_total{store=%q} %g\n", s.Store, s.Reads)
	}
	fmt.Fprintf(w, "# HELP haystack_store_disk_ops_total Disk operations a store issued for reads (re-exported from the store, D10).\n# TYPE haystack_store_disk_ops_total counter\n")
	for _, s := range stores {
		fmt.Fprintf(w, "haystack_store_disk_ops_total{store=%q} %g\n", s.Store, s.DiskOps)
	}
	perRead := 0.0
	if ok := r.reads[0].Load(); ok > 0 {
		perRead = totalDisk / float64(ok)
	}
	fmt.Fprintf(w, "# HELP haystack_disk_ops_per_read Store disk operations per client read since the stores started (about 0 when the cache is warm, about 1 when every read reaches a store).\n# TYPE haystack_disk_ops_per_read gauge\nhaystack_disk_ops_per_read %g\n", perRead)
}
