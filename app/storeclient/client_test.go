package storeclient

import (
	"context"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"
)

// flaky is a fake store whose behaviour can be switched.
type flaky struct {
	failing atomic.Bool
	srv     *httptest.Server
}

func newFlaky(t *testing.T) *flaky {
	f := &flaky{}
	f.srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if f.failing.Load() {
			http.Error(w, "boom", http.StatusInternalServerError)
			return
		}
		if r.URL.Path == "/healthz" {
			w.Write([]byte("ok"))
			return
		}
		w.Write([]byte("bytes"))
	}))
	t.Cleanup(f.srv.Close)
	return f
}

func TestBreakerOpensAfterThreeFailuresAndClosesViaProbe(t *testing.T) {
	good, bad := newFlaky(t), newFlaky(t)
	bad.failing.Store(true)
	c := New(Options{Cooldown: 150 * time.Millisecond})
	ctx := context.Background()

	for i := 0; i < 3; i++ {
		if c.Down(bad.srv.URL) {
			t.Fatalf("breaker opened after only %d failures", i)
		}
		if _, err := c.Get(ctx, bad.srv.URL, 1, 1, "full", 1); err == nil {
			t.Fatal("expected an error from the failing store")
		}
	}
	if !c.Down(bad.srv.URL) {
		t.Fatal("breaker should be open after 3 consecutive failures")
	}

	// a down store is tried last, never first
	for i := 0; i < 20; i++ {
		order := c.Order(ctx, []string{bad.srv.URL, good.srv.URL})
		if order[0] != good.srv.URL || order[1] != bad.srv.URL {
			t.Fatalf("order %v: down store must come last", order)
		}
	}

	// still failing after the cooldown: the probe keeps it open
	time.Sleep(200 * time.Millisecond)
	order := c.Order(ctx, []string{bad.srv.URL, good.srv.URL})
	if order[0] != good.srv.URL || !c.Down(bad.srv.URL) {
		t.Fatalf("failed probe must keep the breaker open: %v", order)
	}

	// the store recovers; after the next cooldown a probe closes the breaker
	bad.failing.Store(false)
	time.Sleep(200 * time.Millisecond)
	c.Order(ctx, []string{bad.srv.URL, good.srv.URL})
	if c.Down(bad.srv.URL) {
		t.Fatal("successful probe must close the breaker")
	}
}

func TestOrderRoundRobinsHealthyStores(t *testing.T) {
	a, b := newFlaky(t), newFlaky(t)
	c := New(Options{})
	first := map[string]int{}
	for i := 0; i < 10; i++ {
		first[c.Order(context.Background(), []string{a.srv.URL, b.srv.URL})[0]]++
	}
	if first[a.srv.URL] != 5 || first[b.srv.URL] != 5 {
		t.Fatalf("round robin is uneven: %v", first)
	}
}

func TestNotFoundDoesNotCountAsFailure(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { http.NotFound(w, r) }))
	defer srv.Close()
	c := New(Options{})
	for i := 0; i < 10; i++ {
		if _, err := c.Get(context.Background(), srv.URL, 1, 1, "full", 1); err != ErrNotFound {
			t.Fatalf("got %v", err)
		}
	}
	if c.Down(srv.URL) {
		t.Fatal("404s are not failures")
	}
}
