package cache

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"

	"haystack/app/directory"
)

func newRedis(t *testing.T) (*miniredis.Miniredis, *redis.Client) {
	t.Helper()
	mr := miniredis.RunT(t)
	rdb := redis.NewClient(Options(mr.Addr(), 150*time.Millisecond))
	t.Cleanup(func() { rdb.Close() })
	return mr, rdb
}

func TestPhotoCache(t *testing.T) {
	ctx := context.Background()
	mr, rdb := newRedis(t)
	p := NewPhotos(rdb)

	if _, err := p.Get(ctx, 1, "full"); !errors.Is(err, ErrMiss) {
		t.Fatalf("empty cache: %v", err)
	}
	if ok, err := p.SetUnlessDeleted(ctx, 1, "full", []byte("img")); !ok || err != nil {
		t.Fatalf("set: %v %v", ok, err)
	}
	if b, err := p.Get(ctx, 1, "full"); err != nil || string(b) != "img" {
		t.Fatalf("get: %q %v", b, err)
	}
	if ttl := mr.TTL("photo:1:full"); ttl != PhotoTTL {
		t.Fatalf("photo TTL %s", ttl)
	}

	// Delete: tombstone + eviction, and a racing backfill is refused.
	if err := p.Invalidate(ctx, 1); err != nil {
		t.Fatal(err)
	}
	if _, err := p.Get(ctx, 1, "full"); !errors.Is(err, ErrMiss) {
		t.Fatal("photo still cached after invalidate")
	}
	if ok, _ := p.SetUnlessDeleted(ctx, 1, "full", []byte("stale")); ok {
		t.Fatal("backfill after delete was accepted")
	}
	if d, _ := p.IsDeleted(ctx, 1); !d {
		t.Fatal("tombstone missing")
	}
	mr.FastForward(TombstoneTTL + time.Second)
	if d, _ := p.IsDeleted(ctx, 1); d {
		t.Fatal("tombstone did not expire")
	}
}

func TestMetaCache(t *testing.T) {
	ctx := context.Background()
	_, rdb := newRedis(t)
	m := NewMeta(rdb)
	ph := directory.Photo{ID: 5, VolumeID: 2, Cookie: 99}
	if _, err := m.GetPhoto(ctx, 5); !errors.Is(err, ErrMiss) {
		t.Fatal(err)
	}
	m.SetPhoto(ctx, ph)
	if got, err := m.GetPhoto(ctx, 5); err != nil || got != ph {
		t.Fatalf("got %+v %v", got, err)
	}
	m.DelPhoto(ctx, 5)
	if _, err := m.GetPhoto(ctx, 5); !errors.Is(err, ErrMiss) {
		t.Fatal("not evicted")
	}
	v := directory.Volume{ID: 2, Replicas: []string{"http://a", "http://b"}}
	m.SetVolume(ctx, v)
	if got, err := m.GetVolume(ctx, 2); err != nil || len(got.Replicas) != 2 {
		t.Fatalf("volume %+v %v", got, err)
	}
}

// A dead Redis must fail fast with an error (callers treat it as a miss).
func TestRedisDownFailsFast(t *testing.T) {
	mr, rdb := newRedis(t)
	p := NewPhotos(rdb)
	mr.Close()
	start := time.Now()
	_, err := p.Get(context.Background(), 1, "full")
	if err == nil || errors.Is(err, ErrMiss) {
		t.Fatalf("expected a connection error, got %v", err)
	}
	if d := time.Since(start); d > 500*time.Millisecond {
		t.Fatalf("took %s, want < 500ms", d)
	}
}
