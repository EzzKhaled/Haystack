package volume

import (
	"errors"
	"fmt"
	"io"
	"log"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"haystack/store/needle"
)

// RecoveryReport describes what Open had to do to rebuild a volume.
type RecoveryReport struct {
	VolumeID       uint64
	IndexRecords   int   // records replayed from .idx
	IndexRebuilt   bool  // .idx was missing or invalid and was recreated
	TailNeedles    int   // needles recovered by scanning the .dat tail
	TruncatedDat   int64 // bytes cut from a torn .dat tail
	TruncatedIdx   int64 // bytes cut from a partial trailing .idx record
	SkippedRecords int   // .idx records pointing outside the .dat file
	Duration       time.Duration
}

// Open loads an existing volume from disk and rebuilds its in-memory index:
//
//  1. validate the .dat superblock;
//  2. replay .idx records in order (later records win, so tombstones win),
//     truncating a partial trailing record; a missing or invalid .idx is
//     recreated empty;
//  3. scan the .dat file from the end of the last indexed needle to EOF,
//     re-indexing needles written before their .idx record was flushed;
//  4. truncate a torn (incomplete or corrupt) needle at the tail.
func Open(dir string, vid uint64, maxSize int64) (*Volume, RecoveryReport, error) {
	start := time.Now()
	rep := RecoveryReport{VolumeID: vid}
	if maxSize <= 0 {
		maxSize = DefaultMaxSize
	}
	datPath, idxPath := Paths(dir, vid)

	dat, err := os.OpenFile(datPath, os.O_RDWR, 0)
	if err != nil {
		return nil, rep, err
	}
	sbBuf := make([]byte, needle.SuperblockSize)
	if _, err := dat.ReadAt(sbBuf, 0); err != nil {
		dat.Close()
		return nil, rep, fmt.Errorf("%s: %w", datPath, needle.ErrSuperblock)
	}
	sb, err := needle.ParseSuperblock(sbBuf, needle.DatMagic)
	if err != nil {
		dat.Close()
		return nil, rep, fmt.Errorf("%s: %w", datPath, err)
	}
	if sb.VolumeID != vid {
		dat.Close()
		return nil, rep, fmt.Errorf("%s: superblock volume id %d, want %d", datPath, sb.VolumeID, vid)
	}
	st, err := dat.Stat()
	if err != nil {
		dat.Close()
		return nil, rep, err
	}
	datSize := st.Size()

	idx, records, idxEnd, err := openIndex(idxPath, vid, &rep)
	if err != nil {
		dat.Close()
		return nil, rep, err
	}

	v := &Volume{
		id: vid, datPath: datPath, idxPath: idxPath, maxSize: maxSize,
		dat: dat, idx: idx,
		index:  make(map[Key]Entry),
		recent: make(map[uint64]time.Time),
		idxEnd: idxEnd,
	}

	// Step 2: replay the index.
	lastValidEnd := int64(needle.SuperblockSize)
	for _, r := range records {
		end := r.Offset + needle.AlignedLen(r.Size)
		if r.Offset < needle.SuperblockSize || end > datSize {
			rep.SkippedRecords++
			continue
		}
		v.index[Key{ID: r.Key, Alt: r.AltKey}] = Entry{Offset: r.Offset, Size: r.Size, Flags: r.Flags}
		if end > lastValidEnd {
			lastValidEnd = end
		}
	}

	// Steps 3–4: scan the tail of .dat for needles the index does not know.
	pos := lastValidEnd
	var tail []needle.IndexRecord
	for pos < datSize {
		n, err := needle.ScanAt(dat, pos, datSize)
		if err != nil {
			rep.TruncatedDat = datSize - pos
			if terr := dat.Truncate(pos); terr != nil {
				v.Close()
				return nil, rep, fmt.Errorf("%s: truncate torn tail: %w", datPath, terr)
			}
			if serr := dat.Sync(); serr != nil {
				v.Close()
				return nil, rep, serr
			}
			break
		}
		r := needle.IndexRecord{Key: n.Key, AltKey: n.AltKey, Flags: n.Flags, Offset: pos, Size: n.Size}
		v.index[Key{ID: n.Key, Alt: n.AltKey}] = Entry{Offset: pos, Size: n.Size, Flags: n.Flags}
		tail = append(tail, r)
		pos += n.Len()
	}
	v.end = pos
	rep.TailNeedles = len(tail)
	if len(tail) > 0 {
		v.appendIndex(tail)
	}
	if err := idx.Sync(); err != nil {
		v.Close()
		return nil, rep, err
	}

	v.recomputeDeletedBytes()
	rep.Duration = time.Since(start)
	return v, rep, nil
}

// openIndex opens (or recreates) the .idx file and returns its complete
// records and the offset after the last complete one.
func openIndex(path string, vid uint64, rep *RecoveryReport) (*os.File, []needle.IndexRecord, int64, error) {
	f, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE, 0o644)
	if err != nil {
		return nil, nil, 0, err
	}
	raw, err := io.ReadAll(f)
	if err != nil {
		f.Close()
		return nil, nil, 0, err
	}

	sb, sbErr := needle.ParseSuperblock(raw, needle.IdxMagic)
	if sbErr != nil || sb.VolumeID != vid {
		// Missing, empty or foreign index: start a fresh one. The .dat
		// tail scan then rebuilds every entry from the needles themselves.
		rep.IndexRebuilt = true
		if err := f.Truncate(0); err != nil {
			f.Close()
			return nil, nil, 0, err
		}
		hdr := needle.Superblock{Magic: needle.IdxMagic, Version: needle.FormatVersion, VolumeID: vid}.Marshal()
		if _, err := f.WriteAt(hdr, 0); err != nil {
			f.Close()
			return nil, nil, 0, err
		}
		return f, nil, needle.SuperblockSize, nil
	}

	body := raw[needle.SuperblockSize:]
	n := len(body) / needle.IndexRecordSize
	end := int64(needle.SuperblockSize + n*needle.IndexRecordSize)
	if partial := int64(len(raw)) - end; partial > 0 {
		rep.TruncatedIdx = partial
		if err := f.Truncate(end); err != nil {
			f.Close()
			return nil, nil, 0, err
		}
	}
	recs := make([]needle.IndexRecord, 0, n)
	for i := 0; i < n; i++ {
		r, _ := needle.ParseIndexRecord(body[i*needle.IndexRecordSize:])
		recs = append(recs, r)
	}
	rep.IndexRecords = n
	return f, recs, end, nil
}

// recomputeDeletedBytes sets deletedBytes to the space compaction could
// reclaim: everything in .dat that is not a live, indexed needle.
func (v *Volume) recomputeDeletedBytes() {
	var live int64
	for _, e := range v.index {
		if !e.Deleted() {
			live += needle.AlignedLen(e.Size)
		}
	}
	v.deletedBytes = v.end - needle.SuperblockSize - live
}

// LoadAll opens every volume found in dir and removes leftovers from an
// interrupted compaction (*.new files).
func LoadAll(dir string, maxSize int64) ([]*Volume, error) {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, err
	}
	leftovers, _ := filepath.Glob(filepath.Join(dir, "haystack_*.new"))
	for _, p := range leftovers {
		log.Printf("recovery: removing interrupted compaction file %s", p)
		os.Remove(p)
	}

	paths, err := filepath.Glob(filepath.Join(dir, "haystack_*.dat"))
	if err != nil {
		return nil, err
	}
	var vols []*Volume
	var errs []error
	for _, p := range paths {
		name := strings.TrimSuffix(strings.TrimPrefix(filepath.Base(p), "haystack_"), ".dat")
		vid, err := strconv.ParseUint(name, 10, 64)
		if err != nil {
			continue
		}
		v, rep, err := Open(dir, vid, maxSize)
		if err != nil {
			errs = append(errs, err)
			continue
		}
		log.Printf("recovery: volume %d: %d idx records replayed, %d tail needles, idx rebuilt=%v, truncated dat=%dB idx=%dB, skipped=%d, %d live needles, took %s",
			vid, rep.IndexRecords, rep.TailNeedles, rep.IndexRebuilt, rep.TruncatedDat, rep.TruncatedIdx, rep.SkippedRecords, v.Stats().LiveNeedles, rep.Duration)
		vols = append(vols, v)
	}
	return vols, errors.Join(errs...)
}

// Load opens every volume in the store's directory and registers it.
func (s *Store) Load() error {
	vols, err := LoadAll(s.dir, s.maxSize)
	for _, v := range vols {
		s.Add(v)
	}
	return err
}
