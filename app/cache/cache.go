// Package cache wraps the two Redis caches:
//
//   - cache1, the photo cache: photo:{id}:{size} -> image bytes, plus the
//     short-lived delete tombstone del:{id} (D4);
//   - dir_cache, the directory cache: meta:{id} and vol:{vid} as JSON.
//
// Every operation has a short timeout and no retries. Callers treat any
// error as a miss, so a dead or partitioned Redis only makes reads slower,
// never failed.
package cache

import (
	"context"
	"encoding/json"
	"errors"
	"strconv"
	"time"

	"github.com/redis/go-redis/v9"

	"haystack/app/directory"
)

// TTLs (D4).
const (
	PhotoTTL     = time.Hour
	TombstoneTTL = 60 * time.Second
	MetaTTL      = 5 * time.Minute
	VolumeTTL    = time.Minute
)

// ErrMiss is returned when a key is not cached.
var ErrMiss = errors.New("cache: miss")

// Options returns go-redis options for a fail-fast cache client.
func Options(addr string, timeout time.Duration) *redis.Options {
	return &redis.Options{
		Addr:         addr,
		DialTimeout:  timeout,
		ReadTimeout:  timeout,
		WriteTimeout: timeout,
		PoolTimeout:  timeout,
		MaxRetries:   -1, // go-redis: 0 means "default (3)", -1 disables retries
		PoolSize:     32,
		MinIdleConns: 2,
		// A killed or restarted Redis leaves dead pooled connections; drop
		// idle ones quickly so recovery is fast.
		ConnMaxIdleTime: 30 * time.Second,
	}
}

func photoKey(id uint64, size string) string {
	return "photo:" + strconv.FormatUint(id, 10) + ":" + size
}
func delKey(id uint64) string  { return "del:" + strconv.FormatUint(id, 10) }
func metaKey(id uint64) string { return "meta:" + strconv.FormatUint(id, 10) }
func volKey(id uint64) string  { return "vol:" + strconv.FormatUint(id, 10) }

// Photos is the photo cache (cache1).
type Photos struct{ rdb *redis.Client }

// NewPhotos wraps a client for cache1.
func NewPhotos(rdb *redis.Client) *Photos { return &Photos{rdb: rdb} }

// Get returns cached bytes, ErrMiss, or a Redis error.
func (p *Photos) Get(ctx context.Context, id uint64, size string) ([]byte, error) {
	b, err := p.rdb.Get(ctx, photoKey(id, size)).Bytes()
	if errors.Is(err, redis.Nil) {
		return nil, ErrMiss
	}
	return b, err
}

// setUnlessDeleted runs atomically inside Redis: it stores the photo only
// if no delete tombstone exists. Because Invalidate writes the tombstone and
// removes the keys atomically too, a read that raced a delete can never put
// the deleted photo back into the cache.
var setUnlessDeleted = redis.NewScript(`
if redis.call('EXISTS', KEYS[2]) == 1 then return 0 end
redis.call('SET', KEYS[1], ARGV[1], 'EX', ARGV[2])
return 1`)

// SetUnlessDeleted backfills the cache after a miss (D4). It reports
// whether the value was stored.
func (p *Photos) SetUnlessDeleted(ctx context.Context, id uint64, size string, data []byte) (bool, error) {
	n, err := setUnlessDeleted.Run(ctx, p.rdb,
		[]string{photoKey(id, size), delKey(id)}, data, int(PhotoTTL/time.Second)).Int()
	return n == 1, err
}

// IsDeleted reports whether a delete tombstone exists for id.
func (p *Photos) IsDeleted(ctx context.Context, id uint64) (bool, error) {
	n, err := p.rdb.Exists(ctx, delKey(id)).Result()
	return n == 1, err
}

// Invalidate writes the delete tombstone and evicts both sizes, in one
// MULTI/EXEC transaction.
func (p *Photos) Invalidate(ctx context.Context, id uint64) error {
	_, err := p.rdb.TxPipelined(ctx, func(pipe redis.Pipeliner) error {
		pipe.Set(ctx, delKey(id), 1, TombstoneTTL)
		pipe.Del(ctx, photoKey(id, "full"), photoKey(id, "thumb"))
		return nil
	})
	return err
}

// Ping checks the connection.
func (p *Photos) Ping(ctx context.Context) error { return p.rdb.Ping(ctx).Err() }

// Meta is the directory cache (dir_cache).
type Meta struct{ rdb *redis.Client }

// NewMeta wraps a client for dir_cache.
func NewMeta(rdb *redis.Client) *Meta { return &Meta{rdb: rdb} }

// GetPhoto returns a cached directory row, ErrMiss, or a Redis error.
func (m *Meta) GetPhoto(ctx context.Context, id uint64) (directory.Photo, error) {
	var p directory.Photo
	return p, m.getJSON(ctx, metaKey(id), &p)
}

// SetPhoto caches a directory row (best effort).
func (m *Meta) SetPhoto(ctx context.Context, p directory.Photo) error {
	return m.setJSON(ctx, metaKey(p.ID), p, MetaTTL)
}

// DelPhoto evicts a directory row.
func (m *Meta) DelPhoto(ctx context.Context, id uint64) error {
	return m.rdb.Del(ctx, metaKey(id)).Err()
}

// GetVolume returns a cached volume, ErrMiss, or a Redis error.
func (m *Meta) GetVolume(ctx context.Context, id uint64) (directory.Volume, error) {
	var v directory.Volume
	return v, m.getJSON(ctx, volKey(id), &v)
}

// SetVolume caches a volume (best effort).
func (m *Meta) SetVolume(ctx context.Context, v directory.Volume) error {
	return m.setJSON(ctx, volKey(v.ID), v, VolumeTTL)
}

// DelVolume evicts a volume (after it turns read-only).
func (m *Meta) DelVolume(ctx context.Context, id uint64) error {
	return m.rdb.Del(ctx, volKey(id)).Err()
}

func (m *Meta) getJSON(ctx context.Context, key string, out any) error {
	b, err := m.rdb.Get(ctx, key).Bytes()
	if errors.Is(err, redis.Nil) {
		return ErrMiss
	}
	if err != nil {
		return err
	}
	return json.Unmarshal(b, out)
}

func (m *Meta) setJSON(ctx context.Context, key string, v any, ttl time.Duration) error {
	b, err := json.Marshal(v)
	if err != nil {
		return err
	}
	return m.rdb.Set(ctx, key, b, ttl).Err()
}
