package volume

import (
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"time"

	"haystack/store/needle"
)

// RecentGrace protects needles Put within this window from orphan removal:
// with store-first write ordering their directory row may not exist yet.
const RecentGrace = 10 * time.Minute

// CompactResult summarises one compaction.
type CompactResult struct {
	VolumeID       uint64        `json:"volume_id"`
	SizeBefore     int64         `json:"size_before"`
	SizeAfter      int64         `json:"size_after"`
	NeedlesKept    int           `json:"needles_kept"`
	NeedlesDropped int           `json:"needles_dropped"`
	Duration       time.Duration `json:"duration_ns"`
}

// Compact rewrites the volume keeping only live needles, reclaiming the
// space of deleted and superseded ones (D5).
//
// keep, if non-nil, is the directory's view: a live needle whose photo id is
// not kept (an orphan from a failed upload, or a photo deleted while this
// replica was unreachable) is dropped too, unless it was Put within
// RecentGrace.
//
// Reads and writes continue during the copy. Only the final step — copy the
// needles appended meanwhile, re-apply deletes that raced the copy, swap the
// files — holds the volume's write lock.
func (v *Volume) Compact(keep func(id uint64) bool) (CompactResult, error) {
	v.compactMu.Lock()
	defer v.compactMu.Unlock()
	start := time.Now()

	// Step 1: snapshot the live needles.
	type item struct {
		k Key
		e Entry
	}
	v.mu.RLock()
	if v.closed {
		v.mu.RUnlock()
		return CompactResult{}, ErrClosed
	}
	snapEnd := v.end
	src := v.dat
	var items []item
	dropped := 0
	cutoff := time.Now().Add(-RecentGrace)
	for k, e := range v.index {
		if e.Deleted() {
			continue
		}
		if keep != nil && !keep(k.ID) {
			if t, ok := v.recent[k.ID]; !ok || t.Before(cutoff) {
				dropped++
				continue
			}
		}
		items = append(items, item{k, e})
	}
	v.mu.RUnlock()
	sort.Slice(items, func(i, j int) bool { return items[i].e.Offset < items[j].e.Offset })

	res := CompactResult{VolumeID: v.id, SizeBefore: snapEnd}

	// Step 2: copy them into new files without holding the lock.
	datNew, idxNew := v.datPath+".new", v.idxPath+".new"
	nd, err := createWithSuperblockTrunc(datNew, needle.DatMagic, v.id)
	if err != nil {
		return res, err
	}
	ni, err := createWithSuperblockTrunc(idxNew, needle.IdxMagic, v.id)
	if err != nil {
		nd.Close()
		os.Remove(datNew)
		return res, err
	}
	fail := func(err error) (CompactResult, error) {
		nd.Close()
		ni.Close()
		os.Remove(datNew)
		os.Remove(idxNew)
		return res, fmt.Errorf("compact volume %d: %w", v.id, err)
	}

	newIndex := make(map[Key]Entry, len(items))
	origOffset := make(map[Key]int64, len(items))
	var recs []needle.IndexRecord
	end := int64(needle.SuperblockSize)
	copyNeedle := func(k Key, e Entry) error {
		buf := make([]byte, needle.AlignedLen(e.Size))
		if _, err := src.ReadAt(buf, e.Offset); err != nil {
			return err
		}
		n, err := needle.Parse(buf)
		if err != nil {
			return fmt.Errorf("needle %d/%d at %d: %w", k.ID, k.Alt, e.Offset, err)
		}
		if _, err := nd.WriteAt(buf, end); err != nil {
			return err
		}
		newIndex[k] = Entry{Offset: end, Size: e.Size, Flags: n.Flags}
		recs = append(recs, needle.IndexRecord{Key: k.ID, AltKey: k.Alt, Flags: n.Flags, Offset: end, Size: e.Size})
		end += int64(len(buf))
		return nil
	}
	for _, it := range items {
		if err := copyNeedle(it.k, it.e); err != nil {
			return fail(err)
		}
		origOffset[it.k] = it.e.Offset
	}

	// Step 3: catch up and swap under the write lock.
	v.mu.Lock()
	defer v.mu.Unlock()
	if v.closed {
		return fail(ErrClosed)
	}

	// 3a. Needles appended after the snapshot (new uploads, overwrites).
	var appended []item
	for k, e := range v.index {
		if e.Offset >= snapEnd {
			appended = append(appended, item{k, e})
		}
	}
	sort.Slice(appended, func(i, j int) bool { return appended[i].e.Offset < appended[j].e.Offset })
	for _, it := range appended {
		if err := copyNeedle(it.k, it.e); err != nil {
			return fail(err)
		}
	}

	// 3b. Deletes that raced the copy: the needle was copied live but is a
	// tombstone now. Flip its flag in the new file and log a tombstone, so
	// neither the index replay nor a full .dat scan can resurrect it.
	for k, off := range origOffset {
		cur := v.index[k]
		ne, ok := newIndex[k]
		if !ok || cur.Offset != off || !cur.Deleted() || ne.Deleted() {
			continue
		}
		if _, err := nd.WriteAt([]byte{needle.FlagDeleted}, ne.Offset+needle.FlagsOffset); err != nil {
			return fail(err)
		}
		ne.Flags = needle.FlagDeleted
		newIndex[k] = ne
		recs = append(recs, needle.IndexRecord{Key: k.ID, AltKey: k.Alt, Flags: needle.FlagDeleted, Offset: ne.Offset, Size: ne.Size})
	}

	ib := make([]byte, len(recs)*needle.IndexRecordSize)
	for i, r := range recs {
		r.MarshalTo(ib[i*needle.IndexRecordSize:])
	}
	if _, err := ni.WriteAt(ib, needle.SuperblockSize); err != nil {
		return fail(err)
	}
	if err := nd.Sync(); err != nil {
		return fail(err)
	}
	if err := ni.Sync(); err != nil {
		return fail(err)
	}

	// 3c. Swap. Remove the old index first: a crash at any point below then
	// leaves a .dat with no matching index, which Open rebuilds by scanning
	// the .dat (delete flags live in the needles themselves). It can never
	// leave an index whose offsets point into the wrong .dat.
	if err := os.Remove(v.idxPath); err != nil && !os.IsNotExist(err) {
		return fail(err)
	}
	if err := os.Rename(datNew, v.datPath); err != nil {
		return fail(err)
	}
	if err := os.Rename(idxNew, v.idxPath); err != nil {
		return fail(err)
	}
	syncDir(filepath.Dir(v.datPath))

	oldDat, oldIdx := v.dat, v.idx
	v.dat, v.idx = nd, ni // the open handles follow the renamed inodes
	v.index = newIndex
	v.end = end
	v.idxEnd = needle.SuperblockSize + int64(len(ib))
	for id, t := range v.recent {
		if t.Before(cutoff) {
			delete(v.recent, id)
		}
	}
	v.recomputeDeletedBytes()
	oldDat.Close()
	oldIdx.Close()

	res.SizeAfter = end
	res.NeedlesKept = len(newIndex)
	res.NeedlesDropped = dropped
	res.Duration = time.Since(start)
	return res, nil
}

func createWithSuperblockTrunc(path string, magic uint32, vid uint64) (*os.File, error) {
	os.Remove(path)
	return createWithSuperblock(path, magic, vid)
}

func syncDir(dir string) {
	if d, err := os.Open(dir); err == nil {
		d.Sync()
		d.Close()
	}
}
