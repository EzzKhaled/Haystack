package flight

import (
	"sync"
	"sync/atomic"
	"testing"
)

func TestDoCoalescesConcurrentCalls(t *testing.T) {
	var g Group
	var runs atomic.Int32
	release := make(chan struct{})
	started := make(chan struct{})

	var wg sync.WaitGroup
	results := make([]any, 5)
	for i := range results {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			v, _, _ := g.Do("k", func() (any, error) {
				runs.Add(1)
				close(started)
				<-release
				return "value", nil
			})
			results[i] = v
		}(i)
	}
	<-started
	// give the other goroutines time to join the in-flight call
	for i := 0; i < 1000 && func() bool { g.mu.Lock(); defer g.mu.Unlock(); return len(g.m) == 0 }(); i++ {
	}
	close(release)
	wg.Wait()
	if runs.Load() != 1 {
		t.Fatalf("fn ran %d times, want 1", runs.Load())
	}
	for _, r := range results {
		if r != "value" {
			t.Fatalf("result %v", r)
		}
	}
}

func TestDoRunsAgainAfterCompletion(t *testing.T) {
	var g Group
	n := 0
	for i := 0; i < 3; i++ {
		g.Do("k", func() (any, error) { n++; return nil, nil })
	}
	if n != 3 {
		t.Fatalf("n=%d", n)
	}
}
