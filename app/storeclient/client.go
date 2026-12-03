// Package storeclient is the app's HTTP client for the photo stores
// (store/server). It adds what the stores themselves do not have:
//
//   - a per-store circuit breaker (design decision D3): after FailThreshold
//     consecutive failures a store is considered down for Cooldown; when the
//     cooldown ends one /healthz probe decides whether it is closed again;
//   - round-robin replica ordering that puts down stores last, so a dead
//     store costs no timeout on every request;
//   - short timeouts (500 ms connect, 1 s to first response byte).
package storeclient

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

// Defaults (D3).
const (
	DefaultFailThreshold = 3
	DefaultCooldown      = 5 * time.Second
)

var (
	// ErrNotFound: the store answered 404 (no such needle, or a stale replica).
	ErrNotFound = errors.New("storeclient: not found")
	// ErrVolumeFull: the store answered 507, the volume stopped accepting writes.
	ErrVolumeFull = errors.New("storeclient: volume full")
)

// Options configure a Client. Zero values select the defaults.
type Options struct {
	FailThreshold  int
	Cooldown       time.Duration
	ConnectTimeout time.Duration // default 500 ms
	ReadTimeout    time.Duration // time to first response byte for GET/DELETE, default 1 s
	WriteTimeout   time.Duration // time to first response byte for PUT, default 5 s
}

// Client talks to the stores. It is safe for concurrent use.
type Client struct {
	opt   Options
	rd    *http.Client // GET, DELETE, probes
	wr    *http.Client // PUT
	admin *http.Client // compaction (can be slow)
	rr    atomic.Uint64

	mu sync.Mutex
	br map[string]*breaker

	now func() time.Time
}

// New returns a Client.
func New(o Options) *Client {
	if o.FailThreshold <= 0 {
		o.FailThreshold = DefaultFailThreshold
	}
	if o.Cooldown <= 0 {
		o.Cooldown = DefaultCooldown
	}
	if o.ConnectTimeout <= 0 {
		o.ConnectTimeout = 500 * time.Millisecond
	}
	if o.ReadTimeout <= 0 {
		o.ReadTimeout = time.Second
	}
	if o.WriteTimeout <= 0 {
		o.WriteTimeout = 5 * time.Second
	}
	mk := func(hdr time.Duration) *http.Client {
		return &http.Client{Transport: &http.Transport{
			DialContext:           (&net.Dialer{Timeout: o.ConnectTimeout}).DialContext,
			ResponseHeaderTimeout: hdr,
			MaxIdleConnsPerHost:   32,
			IdleConnTimeout:       30 * time.Second,
		}}
	}
	return &Client{opt: o, rd: mk(o.ReadTimeout), wr: mk(o.WriteTimeout), admin: mk(0),
		br: map[string]*breaker{}, now: time.Now}
}

// ---- circuit breaker -------------------------------------------------------

type breaker struct {
	mu        sync.Mutex
	fails     int
	openUntil time.Time // zero = closed
	probing   bool
}

func (c *Client) breaker(store string) *breaker {
	c.mu.Lock()
	defer c.mu.Unlock()
	b := c.br[store]
	if b == nil {
		b = &breaker{}
		c.br[store] = b
	}
	return b
}

func (c *Client) success(store string) {
	b := c.breaker(store)
	b.mu.Lock()
	b.fails, b.openUntil = 0, time.Time{}
	b.mu.Unlock()
}

func (c *Client) failure(store string) {
	b := c.breaker(store)
	b.mu.Lock()
	b.fails++
	if b.fails >= c.opt.FailThreshold {
		b.openUntil = c.now().Add(c.opt.Cooldown)
	}
	b.mu.Unlock()
}

// Down reports whether the store's breaker is open (the store is skipped).
func (c *Client) Down(store string) bool {
	b := c.breaker(store)
	b.mu.Lock()
	defer b.mu.Unlock()
	return !b.openUntil.IsZero() // open, or half-open waiting for its probe
}

// ---- replica selection -----------------------------------------------------

// Order returns the replicas in the order they should be tried: round-robin
// start, stores whose breaker is closed first, stores that are down last
// (still tried as a last resort so a wrong breaker can never cause an outage).
// A store whose cooldown ended gets one /healthz probe here; if it answers,
// its breaker closes and it takes part normally.
func (c *Client) Order(ctx context.Context, replicas []string) []string {
	n := len(replicas)
	if n == 0 {
		return nil
	}
	start := int(c.rr.Add(1) % uint64(n))
	var up, down []string
	for i := 0; i < n; i++ {
		s := replicas[(start+i)%n]
		if c.usable(ctx, s) {
			up = append(up, s)
		} else {
			down = append(down, s)
		}
	}
	return append(up, down...)
}

func (c *Client) usable(ctx context.Context, store string) bool {
	b := c.breaker(store)
	b.mu.Lock()
	if b.openUntil.IsZero() {
		b.mu.Unlock()
		return true
	}
	if c.now().Before(b.openUntil) || b.probing {
		b.mu.Unlock()
		return false
	}
	b.probing = true // cooldown over: exactly one caller probes
	b.mu.Unlock()

	ok := c.Healthy(ctx, store)
	b.mu.Lock()
	b.probing = false
	if !ok {
		b.openUntil = c.now().Add(c.opt.Cooldown)
	}
	b.mu.Unlock()
	return ok
}

// Healthy probes GET /healthz and updates the breaker.
func (c *Client) Healthy(ctx context.Context, store string) bool {
	ctx, cancel := context.WithTimeout(ctx, 400*time.Millisecond)
	defer cancel()
	req, _ := http.NewRequestWithContext(ctx, http.MethodGet, store+"/healthz", nil)
	resp, err := c.rd.Do(req)
	if err != nil {
		c.failure(store)
		return false
	}
	io.Copy(io.Discard, resp.Body)
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		c.failure(store)
		return false
	}
	c.success(store)
	return true
}

// ---- store operations ------------------------------------------------------

func url(store string, vid, id uint64) string {
	return fmt.Sprintf("%s/internal/volumes/%d/photos/%d", store, vid, id)
}

// Get fetches one variant (size is "full" or "thumb") from one store.
// It returns ErrNotFound for a 404 and any other error for network
// failures, timeouts and 5xx (those feed the circuit breaker).
func (c *Client) Get(ctx context.Context, store string, vid, id uint64, size string, cookie uint32) ([]byte, error) {
	u := fmt.Sprintf("%s?size=%s&cookie=%d", url(store, vid, id), size, cookie)
	req, _ := http.NewRequestWithContext(ctx, http.MethodGet, u, nil)
	resp, err := c.rd.Do(req)
	if err != nil {
		c.failure(store)
		return nil, err
	}
	defer resp.Body.Close()
	switch {
	case resp.StatusCode == http.StatusOK:
		data, err := io.ReadAll(resp.Body)
		if err != nil {
			c.failure(store)
			return nil, err
		}
		c.success(store)
		return data, nil
	case resp.StatusCode == http.StatusNotFound:
		io.Copy(io.Discard, resp.Body)
		c.success(store) // the store is alive, it just does not have the needle
		return nil, ErrNotFound
	case resp.StatusCode >= 500:
		io.Copy(io.Discard, resp.Body)
		c.failure(store)
		return nil, fmt.Errorf("storeclient: %s answered %d", store, resp.StatusCode)
	default:
		io.Copy(io.Discard, resp.Body)
		return nil, fmt.Errorf("storeclient: %s answered %d", store, resp.StatusCode)
	}
}

// Put writes both variants of a photo (full first, then thumb) to one store.
func (c *Client) Put(ctx context.Context, store string, vid, id uint64, cookie uint32, full, thumb []byte) error {
	body := make([]byte, 0, len(full)+len(thumb))
	body = append(append(body, full...), thumb...)
	u := fmt.Sprintf("%s?cookie=%d&full_len=%d", url(store, vid, id), cookie, len(full))
	req, _ := http.NewRequestWithContext(ctx, http.MethodPut, u, bytes.NewReader(body))
	req.Header.Set("Content-Type", "application/octet-stream")
	resp, err := c.wr.Do(req)
	if err != nil {
		c.failure(store)
		return err
	}
	defer resp.Body.Close()
	io.Copy(io.Discard, resp.Body)
	switch {
	case resp.StatusCode == http.StatusCreated:
		c.success(store)
		return nil
	case resp.StatusCode == http.StatusInsufficientStorage:
		c.success(store)
		return ErrVolumeFull
	case resp.StatusCode >= 500:
		c.failure(store)
	}
	return fmt.Errorf("storeclient: PUT to %s answered %d", store, resp.StatusCode)
}

// Delete tombstones a photo (both sizes) on one store. A store that does not
// have the photo (404) counts as success: the delete is idempotent.
func (c *Client) Delete(ctx context.Context, store string, vid, id uint64) error {
	req, _ := http.NewRequestWithContext(ctx, http.MethodDelete, url(store, vid, id), nil)
	resp, err := c.rd.Do(req)
	if err != nil {
		c.failure(store)
		return err
	}
	defer resp.Body.Close()
	io.Copy(io.Discard, resp.Body)
	switch {
	case resp.StatusCode == http.StatusNoContent, resp.StatusCode == http.StatusNotFound, resp.StatusCode == http.StatusOK:
		c.success(store)
		return nil
	case resp.StatusCode >= 500:
		c.failure(store)
	}
	return fmt.Errorf("storeclient: DELETE on %s answered %d", store, resp.StatusCode)
}

// Compact asks one store to compact a volume. If dropOrphans is true, liveIDs
// is sent and every needle not in it is dropped. It returns the store's JSON.
func (c *Client) Compact(ctx context.Context, store string, vid uint64, liveIDs []uint64, dropOrphans bool) ([]byte, error) {
	var body strings.Builder
	q := ""
	if dropOrphans {
		q = "?orphans=drop"
		for _, id := range liveIDs {
			body.WriteString(strconv.FormatUint(id, 10))
			body.WriteByte('\n')
		}
	}
	u := fmt.Sprintf("%s/internal/volumes/%d/compact%s", store, vid, q)
	req, _ := http.NewRequestWithContext(ctx, http.MethodPost, u, strings.NewReader(body.String()))
	resp, err := c.admin.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	out, _ := io.ReadAll(resp.Body)
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("storeclient: compact on %s answered %d: %s", store, resp.StatusCode, strings.TrimSpace(string(out)))
	}
	return out, nil
}

// Totals scrapes a store's /metrics for its read and disk-operation counters
// (design decision D10: the app re-exports them).
func (c *Client) Totals(ctx context.Context, store string) (reads, diskOps float64, err error) {
	ctx, cancel := context.WithTimeout(ctx, 400*time.Millisecond)
	defer cancel()
	req, _ := http.NewRequestWithContext(ctx, http.MethodGet, store+"/metrics", nil)
	resp, err := c.rd.Do(req)
	if err != nil {
		return 0, 0, err
	}
	defer resp.Body.Close()
	data, err := io.ReadAll(resp.Body)
	if err != nil {
		return 0, 0, err
	}
	for _, line := range strings.Split(string(data), "\n") {
		f := strings.Fields(line)
		if len(f) != 2 {
			continue
		}
		v, perr := strconv.ParseFloat(f[1], 64)
		if perr != nil {
			continue
		}
		switch f[0] {
		case "haystack_store_reads_total":
			reads = v
		case "haystack_store_disk_ops_total":
			diskOps = v
		}
	}
	return reads, diskOps, nil
}
