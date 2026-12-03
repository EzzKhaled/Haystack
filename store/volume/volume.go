// Package volume is the Haystack store engine: one physical volume is a
// pair of files, haystack_<vid>.dat (needles) and haystack_<vid>.idx (index
// records), plus an in-memory map from (photo id, variant) to the needle's
// offset and size. A read is one map lookup and one pread.
package volume

import (
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"time"

	"haystack/store/needle"
)

// DefaultMaxSize is the size at which a volume stops accepting writes (D7).
const DefaultMaxSize int64 = 1 << 30

// Errors returned by Volume operations.
var (
	ErrNotFound   = errors.New("volume: needle not found")
	ErrVolumeFull = errors.New("volume: volume is full")
	ErrClosed     = errors.New("volume: volume is closed")
	ErrExists     = errors.New("volume: files already exist (recovery required)")
)

// Key identifies one stored variant of a photo.
type Key struct {
	ID  uint64 // photo id
	Alt uint32 // needle.AltFull or needle.AltThumb
}

// Entry is what the store keeps in RAM per variant: no photo bytes, just
// enough to issue a single pread.
type Entry struct {
	Offset int64
	Size   uint32
	Flags  uint8
}

// Deleted reports whether the entry is a tombstone.
func (e Entry) Deleted() bool { return e.Flags&needle.FlagDeleted != 0 }

// file is the subset of *os.File the volume uses; tests wrap it to count
// disk operations.
type file interface {
	io.ReaderAt
	io.WriterAt
	Sync() error
	Truncate(size int64) error
	Close() error
}

// Variant is one needle to store as part of a Put.
type Variant struct {
	Alt  uint32
	Data []byte
}

// Stats is a snapshot of a volume's counters.
type Stats struct {
	ID           uint64
	Size         int64 // bytes used in .dat, including the superblock
	MaxSize      int64
	LiveNeedles  int
	DeletedBytes int64 // reclaimable by compaction
	Reads        uint64
	DiskOps      uint64
}

// Volume is one .dat/.idx pair with its in-memory index. It is safe for
// concurrent use: reads share an RWMutex read lock, writes are serialised.
type Volume struct {
	id      uint64
	datPath string
	idxPath string
	maxSize int64

	mu           sync.RWMutex
	dat          file
	idx          file
	index        map[Key]Entry
	end          int64 // next append offset in .dat
	idxEnd       int64 // next append offset in .idx
	deletedBytes int64
	closed       bool
	// recent records when each photo was last Put in this process, so
	// compaction never drops a needle whose directory row is still being
	// committed (store-first write ordering).
	recent map[uint64]time.Time

	compactMu sync.Mutex // one compaction at a time

	reads   atomic.Uint64
	diskOps atomic.Uint64
}

// Paths returns the .dat and .idx paths of volume vid inside dir.
func Paths(dir string, vid uint64) (dat, idx string) {
	base := filepath.Join(dir, fmt.Sprintf("haystack_%d", vid))
	return base + ".dat", base + ".idx"
}

// Create makes a new, empty volume. It fails with ErrExists if either file
// is already present, so existing data is never overwritten; use Open for
// those.
func Create(dir string, vid uint64, maxSize int64) (*Volume, error) {
	if maxSize <= 0 {
		maxSize = DefaultMaxSize
	}
	datPath, idxPath := Paths(dir, vid)
	for _, p := range []string{datPath, idxPath} {
		if _, err := os.Stat(p); err == nil {
			return nil, fmt.Errorf("%w: %s", ErrExists, p)
		}
	}
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, err
	}

	dat, err := createWithSuperblock(datPath, needle.DatMagic, vid)
	if err != nil {
		return nil, err
	}
	idx, err := createWithSuperblock(idxPath, needle.IdxMagic, vid)
	if err != nil {
		dat.Close()
		os.Remove(datPath)
		return nil, err
	}
	return &Volume{
		id:      vid,
		datPath: datPath,
		idxPath: idxPath,
		maxSize: maxSize,
		dat:     dat,
		idx:     idx,
		index:   make(map[Key]Entry),
		recent:  make(map[uint64]time.Time),
		end:     needle.SuperblockSize,
		idxEnd:  needle.SuperblockSize,
	}, nil
}

func createWithSuperblock(path string, magic uint32, vid uint64) (*os.File, error) {
	f, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE|os.O_EXCL, 0o644)
	if err != nil {
		return nil, err
	}
	sb := needle.Superblock{Magic: magic, Version: needle.FormatVersion, VolumeID: vid}
	if _, err := f.WriteAt(sb.Marshal(), 0); err != nil {
		f.Close()
		return nil, err
	}
	if err := f.Sync(); err != nil {
		f.Close()
		return nil, err
	}
	return f, nil
}

// ID returns the volume id.
func (v *Volume) ID() uint64 { return v.id }

// Put appends one needle per variant for photo id, all in a single write
// followed by a single fsync (D9), then updates RAM and appends the index
// records. Re-putting an existing key appends a new needle and the index
// points at the newest one; the old needle becomes garbage for compaction.
func (v *Volume) Put(id uint64, cookie uint32, variants ...Variant) error {
	if len(variants) == 0 {
		return errors.New("volume: put with no variants")
	}

	// Encode outside the lock.
	var buf []byte
	recs := make([]needle.IndexRecord, 0, len(variants))
	for _, vr := range variants {
		b, err := needle.New(id, vr.Alt, cookie, vr.Data).Marshal()
		if err != nil {
			return err
		}
		recs = append(recs, needle.IndexRecord{
			Key: id, AltKey: vr.Alt, Flags: needle.FlagLive,
			Offset: int64(len(buf)), // relative; fixed up below
			Size:   uint32(len(vr.Data)),
		})
		buf = append(buf, b...)
	}

	v.mu.Lock()
	defer v.mu.Unlock()
	if v.closed {
		return ErrClosed
	}
	if v.end+int64(len(buf)) > v.maxSize {
		return ErrVolumeFull
	}

	start := v.end
	if _, err := v.dat.WriteAt(buf, start); err != nil {
		v.dat.Truncate(start) // drop a partial append; recovery would too
		return fmt.Errorf("volume %d: append: %w", v.id, err)
	}
	if err := v.dat.Sync(); err != nil {
		v.dat.Truncate(start)
		return fmt.Errorf("volume %d: fsync: %w", v.id, err)
	}
	v.end = start + int64(len(buf))
	v.recent[id] = time.Now()

	for i := range recs {
		recs[i].Offset += start
		k := Key{ID: id, Alt: recs[i].AltKey}
		if old, ok := v.index[k]; ok && !old.Deleted() {
			v.deletedBytes += needle.AlignedLen(old.Size) // superseded needle
		}
		v.index[k] = Entry{Offset: recs[i].Offset, Size: recs[i].Size, Flags: needle.FlagLive}
	}

	// The .dat append is already durable, so the photo is stored. Index
	// records are not fsynced: recovery re-derives any missing ones from
	// the .dat tail (T3). A failed index write is therefore not fatal.
	v.appendIndex(recs)
	return nil
}

// appendIndex writes recs at the end of .idx. Caller holds v.mu.
func (v *Volume) appendIndex(recs []needle.IndexRecord) {
	b := make([]byte, len(recs)*needle.IndexRecordSize)
	for i, r := range recs {
		r.MarshalTo(b[i*needle.IndexRecordSize:])
	}
	if _, err := v.idx.WriteAt(b, v.idxEnd); err == nil {
		v.idxEnd += int64(len(b))
	}
}

// Get returns the data of one variant. It costs one map lookup and exactly
// one pread. A missing, deleted or wrong-cookie needle is ErrNotFound.
func (v *Volume) Get(id uint64, alt uint32, cookie uint32) ([]byte, error) {
	v.mu.RLock()
	defer v.mu.RUnlock() // held across the read so compaction cannot swap the file under us
	if v.closed {
		return nil, ErrClosed
	}
	e, ok := v.index[Key{ID: id, Alt: alt}]
	if !ok || e.Deleted() {
		return nil, ErrNotFound
	}

	v.reads.Add(1)
	v.diskOps.Add(1)
	n, err := needle.ReadAt(v.dat, e.Offset, e.Size)
	if err != nil {
		return nil, fmt.Errorf("volume %d: read %d/%d at %d: %w", v.id, id, alt, e.Offset, err)
	}
	if n.Key != id || n.AltKey != alt {
		return nil, fmt.Errorf("volume %d: index points at wrong needle %d/%d", v.id, n.Key, n.AltKey)
	}
	if n.Deleted() || n.Cookie != cookie {
		return nil, ErrNotFound
	}
	return n.Data, nil
}

// Delete tombstones the given variants of photo id (both if none are
// given): flag in RAM, flag byte rewritten in place in .dat, one fsync,
// then a tombstone record appended to .idx. Deleting an already-deleted
// variant is a no-op. If no requested variant exists, it is ErrNotFound.
func (v *Volume) Delete(id uint64, alts ...uint32) error {
	if len(alts) == 0 {
		alts = []uint32{needle.AltFull, needle.AltThumb}
	}

	v.mu.Lock()
	defer v.mu.Unlock()
	if v.closed {
		return ErrClosed
	}

	found := false
	var recs []needle.IndexRecord
	for _, alt := range alts {
		k := Key{ID: id, Alt: alt}
		e, ok := v.index[k]
		if !ok {
			continue
		}
		found = true
		if e.Deleted() {
			continue
		}
		if _, err := v.dat.WriteAt([]byte{needle.FlagDeleted}, e.Offset+needle.FlagsOffset); err != nil {
			return fmt.Errorf("volume %d: write delete flag: %w", v.id, err)
		}
		recs = append(recs, needle.IndexRecord{Key: id, AltKey: alt, Flags: needle.FlagDeleted, Offset: e.Offset, Size: e.Size})
	}
	if !found {
		return ErrNotFound
	}
	if len(recs) == 0 {
		return nil
	}
	if err := v.dat.Sync(); err != nil {
		return fmt.Errorf("volume %d: fsync: %w", v.id, err)
	}
	for _, r := range recs {
		v.index[Key{ID: id, Alt: r.AltKey}] = Entry{Offset: r.Offset, Size: r.Size, Flags: needle.FlagDeleted}
		v.deletedBytes += needle.AlignedLen(r.Size)
	}
	v.appendIndex(recs)
	return nil
}

// Stats returns a snapshot of the volume's counters.
func (v *Volume) Stats() Stats {
	v.mu.RLock()
	defer v.mu.RUnlock()
	live := 0
	for _, e := range v.index {
		if !e.Deleted() {
			live++
		}
	}
	return Stats{
		ID: v.id, Size: v.end, MaxSize: v.maxSize,
		LiveNeedles: live, DeletedBytes: v.deletedBytes,
		Reads: v.reads.Load(), DiskOps: v.diskOps.Load(),
	}
}

// Close syncs and closes both files. Further calls return ErrClosed.
func (v *Volume) Close() error {
	v.mu.Lock()
	defer v.mu.Unlock()
	if v.closed {
		return nil
	}
	v.closed = true
	return errors.Join(v.idx.Sync(), v.idx.Close(), v.dat.Sync(), v.dat.Close())
}
