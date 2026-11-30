// Package main implements the Haystack Store: an append-only volume engine with
// an in-memory index, so that a read costs exactly one disk operation.
//
// Needle (record) layout inside a volume file:
//
//	magic(4) flags(1) keylen(2) datalen(4) | key | data | crc32(data)(4)
//
// A delete appends a tombstone needle (flags=1, no data). The index maps
// key -> (volume, offset of data, size) and lives only in RAM; it is rebuilt by
// scanning the volume files on start-up.
package main

import (
	"bufio"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"log"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

const (
	magic     uint32 = 0x48415953 // "HAYS"
	hdrLen           = 11
	crcLen           = 4
	flagTomb  byte   = 1
	maxKey           = 512
	maxNeedle        = 64 << 20
)

var (
	ErrNotFound = errors.New("not found")
	ErrCorrupt  = errors.New("checksum mismatch")
)

type entry struct {
	vol     uint32
	dataOff int64
	size    uint32
}

type Store struct {
	dir    string
	maxVol int64
	fsync  bool

	writeMu sync.Mutex   // serialises appenders and compaction
	mu      sync.RWMutex // protects everything below
	index   map[string]entry
	files   map[uint32]*os.File
	active  uint32
	actSize int64
	total   int64 // bytes on disk in all volumes
	live    int64 // bytes occupied by live needles

	Reads, DiskReads, Misses, Writes, Deletes, Compactions, Reclaimed atomic.Int64
	RebuildDur                                                        time.Duration
}

func recLen(key string, size uint32) int64 { return int64(hdrLen + len(key) + int(size) + crcLen) }

func volName(id uint32) string { return fmt.Sprintf("vol-%06d.dat", id) }

func encode(key string, data []byte, flags byte) []byte {
	b := make([]byte, hdrLen+len(key)+len(data)+crcLen)
	binary.BigEndian.PutUint32(b[0:], magic)
	b[4] = flags
	binary.BigEndian.PutUint16(b[5:], uint16(len(key)))
	binary.BigEndian.PutUint32(b[7:], uint32(len(data)))
	copy(b[hdrLen:], key)
	copy(b[hdrLen+len(key):], data)
	binary.BigEndian.PutUint32(b[len(b)-crcLen:], crc32.ChecksumIEEE(data))
	return b
}

func exists(p string) bool { _, err := os.Stat(p); return err == nil }

func syncDir(p string) {
	if d, err := os.Open(p); err == nil {
		d.Sync()
		d.Close()
	}
}

// recoverDirs finishes or rolls back a compaction that was interrupted by a crash.
func recoverDirs(dir string) error {
	vols, nw, old := filepath.Join(dir, "vols"), filepath.Join(dir, "vols.new"), filepath.Join(dir, "vols.old")
	if exists(nw) {
		if exists(filepath.Join(nw, "COMPLETE")) {
			if exists(vols) {
				os.RemoveAll(old)
				if err := os.Rename(vols, old); err != nil {
					return err
				}
			}
			if err := os.Rename(nw, vols); err != nil {
				return err
			}
			os.Remove(filepath.Join(vols, "COMPLETE"))
		} else {
			os.RemoveAll(nw)
		}
	}
	if !exists(vols) && exists(old) {
		if err := os.Rename(old, vols); err != nil {
			return err
		}
	}
	if exists(vols) {
		os.RemoveAll(old)
	}
	return nil
}

// Open opens (and, if needed, rebuilds the in-memory index of) a store.
func Open(dir string, maxVol int64, fsync bool) (*Store, error) {
	start := time.Now()
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, err
	}
	if err := recoverDirs(dir); err != nil {
		return nil, err
	}
	vd := filepath.Join(dir, "vols")
	if err := os.MkdirAll(vd, 0o755); err != nil {
		return nil, err
	}
	s := &Store{dir: dir, maxVol: maxVol, fsync: fsync, index: map[string]entry{}, files: map[uint32]*os.File{}}

	names, _ := filepath.Glob(filepath.Join(vd, "vol-*.dat"))
	sort.Strings(names)
	for i, n := range names {
		var id uint32
		if _, err := fmt.Sscanf(filepath.Base(n), "vol-%06d.dat", &id); err != nil {
			continue
		}
		f, err := os.OpenFile(n, os.O_RDWR, 0o644)
		if err != nil {
			return nil, err
		}
		last := i == len(names)-1
		size, err := s.scan(id, f, last)
		if err != nil {
			return nil, err
		}
		s.files[id] = f
		s.total += size
		if last {
			s.active, s.actSize = id, size
		}
	}
	if len(s.files) == 0 {
		f, err := os.OpenFile(filepath.Join(vd, volName(0)), os.O_RDWR|os.O_CREATE|os.O_EXCL, 0o644)
		if err != nil {
			return nil, err
		}
		s.files[0] = f
		syncDir(vd)
	}
	s.RebuildDur = time.Since(start)
	log.Printf("store opened: %d volumes, %d live keys, %d bytes, rebuild took %s", len(s.files), len(s.index), s.total, s.RebuildDur)
	return s, nil
}

func (s *Store) setLocked(key string, e entry) {
	if old, ok := s.index[key]; ok {
		s.live -= recLen(key, old.size)
	}
	s.index[key] = e
	s.live += recLen(key, e.size)
}

func (s *Store) dropLocked(key string) {
	if old, ok := s.index[key]; ok {
		s.live -= recLen(key, old.size)
		delete(s.index, key)
	}
}

// scan replays one volume into the index. A torn / corrupt tail (crash during
// append) is detected by magic + CRC and cut off in the last volume.
func (s *Store) scan(id uint32, f *os.File, last bool) (int64, error) {
	st, err := f.Stat()
	if err != nil {
		return 0, err
	}
	fileSize := st.Size()
	r := bufio.NewReaderSize(io.NewSectionReader(f, 0, fileSize), 1<<20)
	hdr := make([]byte, hdrLen)
	var off int64
	for {
		if _, err := io.ReadFull(r, hdr); err != nil {
			break
		}
		if binary.BigEndian.Uint32(hdr[0:]) != magic {
			break
		}
		flags := hdr[4]
		kl := int(binary.BigEndian.Uint16(hdr[5:]))
		dl := int(binary.BigEndian.Uint32(hdr[7:]))
		if kl == 0 || kl > maxKey || dl > maxNeedle {
			break
		}
		body := make([]byte, kl+dl+crcLen)
		if _, err := io.ReadFull(r, body); err != nil {
			break
		}
		data := body[kl : kl+dl]
		if crc32.ChecksumIEEE(data) != binary.BigEndian.Uint32(body[kl+dl:]) {
			break
		}
		key := string(body[:kl])
		if flags&flagTomb != 0 {
			s.dropLocked(key)
		} else {
			s.setLocked(key, entry{id, off + hdrLen + int64(kl), uint32(dl)})
		}
		off += int64(hdrLen + kl + dl + crcLen)
	}
	if off < fileSize {
		log.Printf("volume %d: invalid tail at offset %d (file size %d)", id, off, fileSize)
		if last {
			if err := f.Truncate(off); err != nil {
				return 0, err
			}
			return off, nil
		}
	}
	return fileSize, nil
}

func (s *Store) rollLocked() error {
	id := s.active + 1
	f, err := os.OpenFile(filepath.Join(s.dir, "vols", volName(id)), os.O_RDWR|os.O_CREATE|os.O_EXCL, 0o644)
	if err != nil {
		return err
	}
	syncDir(filepath.Join(s.dir, "vols"))
	s.mu.Lock()
	s.files[id] = f
	s.active, s.actSize = id, 0
	s.mu.Unlock()
	return nil
}

// appendLocked appends one encoded record to the active volume (writeMu held).
func (s *Store) appendLocked(rec []byte) (int64, uint32, error) {
	if s.actSize > 0 && s.actSize+int64(len(rec)) > s.maxVol {
		if err := s.rollLocked(); err != nil {
			return 0, 0, err
		}
	}
	f := s.files[s.active]
	off := s.actSize
	if _, err := f.WriteAt(rec, off); err != nil {
		f.Truncate(off)
		return 0, 0, err
	}
	if s.fsync {
		if err := f.Sync(); err != nil {
			return 0, 0, err
		}
	}
	s.mu.Lock()
	s.actSize += int64(len(rec))
	s.total += int64(len(rec))
	s.mu.Unlock()
	return off, s.active, nil
}

func (s *Store) Put(key string, data []byte) error {
	if len(key) == 0 || len(key) > maxKey || len(data) > maxNeedle {
		return errors.New("invalid key or size")
	}
	s.writeMu.Lock()
	defer s.writeMu.Unlock()
	off, vol, err := s.appendLocked(encode(key, data, 0))
	if err != nil {
		return err
	}
	s.mu.Lock()
	s.setLocked(key, entry{vol, off + hdrLen + int64(len(key)), uint32(len(data))})
	s.mu.Unlock()
	s.Writes.Add(1)
	return nil
}

// Get performs ONE pread (data + checksum) after an in-memory index lookup.
func (s *Store) Get(key string) ([]byte, error) {
	s.Reads.Add(1)
	s.mu.RLock()
	defer s.mu.RUnlock()
	e, ok := s.index[key]
	if !ok {
		s.Misses.Add(1)
		return nil, ErrNotFound
	}
	buf := make([]byte, int(e.size)+crcLen)
	s.DiskReads.Add(1)
	n, err := s.files[e.vol].ReadAt(buf, e.dataOff)
	if n != len(buf) {
		if err == nil {
			err = io.ErrUnexpectedEOF
		}
		return nil, err
	}
	if crc32.ChecksumIEEE(buf[:e.size]) != binary.BigEndian.Uint32(buf[e.size:]) {
		return nil, ErrCorrupt
	}
	return buf[:e.size], nil
}

// Delete appends a tombstone and removes the key from the index.
func (s *Store) Delete(key string) (bool, error) {
	s.writeMu.Lock()
	defer s.writeMu.Unlock()
	s.mu.RLock()
	_, ok := s.index[key]
	s.mu.RUnlock()
	if !ok {
		return false, nil
	}
	if _, _, err := s.appendLocked(encode(key, nil, flagTomb)); err != nil {
		return false, err
	}
	s.mu.Lock()
	s.dropLocked(key)
	s.mu.Unlock()
	s.Deletes.Add(1)
	return true, nil
}

type Stats struct {
	Keys, Volumes    int
	TotalBytes, Live int64
	GarbageRatio     float64
	RebuildSeconds   float64
}

func (s *Store) Stats() Stats {
	s.mu.RLock()
	defer s.mu.RUnlock()
	st := Stats{Keys: len(s.index), Volumes: len(s.files), TotalBytes: s.total, Live: s.live, RebuildSeconds: s.RebuildDur.Seconds()}
	if s.total > 0 {
		st.GarbageRatio = float64(s.total-s.live) / float64(s.total)
	}
	return st
}

func (s *Store) swapDirs() error {
	vols, nw, old := filepath.Join(s.dir, "vols"), filepath.Join(s.dir, "vols.new"), filepath.Join(s.dir, "vols.old")
	os.RemoveAll(old)
	if err := os.Rename(vols, old); err != nil {
		return err
	}
	if err := os.Rename(nw, vols); err != nil {
		os.Rename(old, vols) // roll back
		return err
	}
	os.Remove(filepath.Join(vols, "COMPLETE"))
	syncDir(s.dir)
	return nil
}

// Compact rewrites all volumes keeping only live needles (tombstones and
// overwritten needles disappear). Readers keep working during the copy; writers
// wait. The switch-over is crash safe (see recoverDirs).
func (s *Store) Compact() (int64, error) {
	s.writeMu.Lock()
	defer s.writeMu.Unlock()

	s.mu.RLock()
	before := s.total
	keys := make([]string, 0, len(s.index))
	snap := make(map[string]entry, len(s.index))
	for k, e := range s.index {
		keys = append(keys, k)
		snap[k] = e
	}
	s.mu.RUnlock()
	sort.Strings(keys)

	nd := filepath.Join(s.dir, "vols.new")
	os.RemoveAll(nd)
	if err := os.MkdirAll(nd, 0o755); err != nil {
		return 0, err
	}
	newFiles := map[uint32]*os.File{}
	closeNew := func() {
		for _, f := range newFiles {
			f.Close()
		}
		os.RemoveAll(nd)
	}
	openNew := func(id uint32) (*os.File, error) {
		f, err := os.OpenFile(filepath.Join(nd, volName(id)), os.O_RDWR|os.O_CREATE|os.O_EXCL, 0o644)
		if err == nil {
			newFiles[id] = f
		}
		return f, err
	}
	var cur uint32
	f, err := openNew(0)
	if err != nil {
		closeNew()
		return 0, err
	}
	newIndex := make(map[string]entry, len(keys))
	var curSize, newLive int64
	for _, k := range keys {
		e := snap[k]
		buf := make([]byte, int(e.size)+crcLen)
		s.mu.RLock()
		n, rerr := s.files[e.vol].ReadAt(buf, e.dataOff)
		s.mu.RUnlock()
		if n != len(buf) || crc32.ChecksumIEEE(buf[:e.size]) != binary.BigEndian.Uint32(buf[e.size:]) {
			closeNew()
			return 0, fmt.Errorf("compaction: cannot read %q: %v", k, rerr)
		}
		rec := encode(k, buf[:e.size], 0)
		if curSize > 0 && curSize+int64(len(rec)) > s.maxVol {
			f.Sync()
			cur++
			if f, err = openNew(cur); err != nil {
				closeNew()
				return 0, err
			}
			curSize = 0
		}
		if _, err := f.WriteAt(rec, curSize); err != nil {
			closeNew()
			return 0, err
		}
		newIndex[k] = entry{cur, curSize + hdrLen + int64(len(k)), e.size}
		curSize += int64(len(rec))
		newLive += int64(len(rec))
	}
	for _, nf := range newFiles {
		nf.Sync()
	}
	if err := os.WriteFile(filepath.Join(nd, "COMPLETE"), []byte("ok"), 0o644); err != nil {
		closeNew()
		return 0, err
	}
	syncDir(nd)

	s.mu.Lock()
	if err := s.swapDirs(); err != nil {
		s.mu.Unlock()
		closeNew()
		return 0, err
	}
	oldFiles := s.files
	s.files, s.index = newFiles, newIndex
	s.active, s.actSize = cur, curSize
	s.total, s.live = newLive, newLive
	after := s.total
	s.mu.Unlock()
	for _, of := range oldFiles {
		of.Close()
	}
	os.RemoveAll(filepath.Join(s.dir, "vols.old"))
	s.Compactions.Add(1)
	s.Reclaimed.Add(before - after)
	log.Printf("compaction done: %d -> %d bytes (%d keys)", before, after, len(keys))
	return before - after, nil
}

func validKey(k string) bool { return k != "" && !strings.ContainsAny(k, "/\x00") }
