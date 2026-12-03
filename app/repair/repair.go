// Package repair replays the writes and deletes a replica missed while it was
// down or partitioned (the pending_repairs table, D2). A put repair copies the
// photo from a healthy replica; a delete repair re-sends the tombstone.
package repair

import (
	"context"
	"errors"
	"log"
	"time"

	"haystack/app/directory"
	"haystack/app/metrics"
	"haystack/app/storeclient"
)

// Worker replays pending repairs.
type Worker struct {
	Dir      directory.Directory
	Stores   *storeclient.Client
	Metrics  *metrics.Registry
	Interval time.Duration // default 2 s
	Batch    int           // default 100
}

// Run loops until ctx is cancelled.
func (w *Worker) Run(ctx context.Context) {
	iv := w.Interval
	if iv <= 0 {
		iv = 2 * time.Second
	}
	t := time.NewTicker(iv)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			if _, err := w.Once(ctx); err != nil {
				log.Printf("repair: %v", err)
			}
		}
	}
}

// Once makes one pass over the pending repairs and returns how many it completed.
func (w *Worker) Once(ctx context.Context) (done int, err error) {
	batch := w.Batch
	if batch <= 0 {
		batch = 100
	}
	repairs, err := w.Dir.PendingRepairs(ctx, batch)
	if err != nil {
		return 0, err
	}
	if w.Metrics != nil {
		w.Metrics.PendingRepairs.Store(int64(len(repairs)))
	}
	healthy := map[string]bool{} // one probe per store per pass
	for _, r := range repairs {
		ok, seen := healthy[r.Store]
		if !seen {
			ok = w.Stores.Healthy(ctx, r.Store)
			healthy[r.Store] = ok
		}
		if !ok {
			continue // still down: try again next pass
		}
		var rerr error
		switch r.Op {
		case directory.OpDelete:
			rerr = w.Stores.Delete(ctx, r.Store, r.VolumeID, r.PhotoID)
		case directory.OpPut:
			rerr = w.replay(ctx, r)
		default:
			rerr = nil // unknown op: drop it
		}
		if rerr != nil {
			log.Printf("repair %d (%s photo %d on %s): %v", r.ID, r.Op, r.PhotoID, r.Store, rerr)
			continue
		}
		if err := w.Dir.DeleteRepair(ctx, r.ID); err != nil {
			return done, err
		}
		done++
		if w.Metrics != nil {
			w.Metrics.RepairsDone.Add(1)
		}
	}
	return done, nil
}

// replay copies a photo that a replica missed from another replica.
func (w *Worker) replay(ctx context.Context, r directory.Repair) error {
	p, err := w.Dir.GetPhoto(ctx, r.PhotoID)
	if errors.Is(err, directory.ErrNotFound) {
		return nil // never committed: nothing to repair
	}
	if err != nil {
		return err
	}
	if p.Deleted {
		return nil // deleted meanwhile; the delete path handles the stores
	}
	vol, err := w.Dir.GetVolume(ctx, p.VolumeID)
	if err != nil {
		return err
	}
	var full, thumb []byte
	for _, src := range vol.Replicas {
		if src == r.Store {
			continue
		}
		f, ferr := w.Stores.Get(ctx, src, p.VolumeID, p.ID, "full", p.Cookie)
		t, terr := w.Stores.Get(ctx, src, p.VolumeID, p.ID, "thumb", p.Cookie)
		if ferr == nil && terr == nil {
			full, thumb = f, t
			break
		}
	}
	if full == nil {
		return errors.New("no healthy source replica")
	}
	if err := w.Stores.Put(ctx, r.Store, p.VolumeID, p.ID, p.Cookie, full, thumb); err != nil {
		return err
	}
	// The photo may have been deleted while we copied; do not leave its bytes behind.
	if cur, err := w.Dir.GetPhoto(ctx, p.ID); err == nil && cur.Deleted {
		return w.Stores.Delete(ctx, r.Store, p.VolumeID, p.ID)
	}
	return nil
}
