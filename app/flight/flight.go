// Package flight coalesces concurrent calls for the same key into one
// execution (a tiny singleflight). While one cold read is fetching a photo
// from a store, every other concurrent read of the same photo waits for that
// result instead of hitting the store again.
package flight

import "sync"

type call struct {
	wg  sync.WaitGroup
	val any
	err error
}

// Group is a set of in-flight calls keyed by string.
type Group struct {
	mu sync.Mutex
	m  map[string]*call
}

// Do runs fn once per key at a time. Callers that arrive while fn is
// running wait and receive the same result; shared reports whether the
// result was shared with another caller.
func (g *Group) Do(key string, fn func() (any, error)) (v any, err error, shared bool) {
	g.mu.Lock()
	if g.m == nil {
		g.m = make(map[string]*call)
	}
	if c, ok := g.m[key]; ok {
		g.mu.Unlock()
		c.wg.Wait()
		return c.val, c.err, true
	}
	c := new(call)
	c.wg.Add(1)
	g.m[key] = c
	g.mu.Unlock()

	defer func() {
		g.mu.Lock()
		delete(g.m, key)
		g.mu.Unlock()
		c.wg.Done()
	}()
	c.val, c.err = fn()
	return c.val, c.err, false
}
