package volume

import (
	"bytes"
	"errors"
	"fmt"
	"os"
	"sync"
	"sync/atomic"
	"testing"

	"haystack/store/needle"
)

// countingFile counts every ReadAt/WriteAt/Sync that reaches the real file.
type countingFile struct {
	file
	reads, writes, syncs atomic.Int64
}

func (c *countingFile) ReadAt(p []byte, off int64) (int, error) {
	c.reads.Add(1)
	return c.file.ReadAt(p, off)
}
func (c *countingFile) WriteAt(p []byte, off int64) (int, error) {
	c.writes.Add(1)
	return c.file.WriteAt(p, off)
}
func (c *countingFile) Sync() error { c.syncs.Add(1); return c.file.Sync() }

func newVolume(t *testing.T, maxSize int64) (*Volume, *countingFile) {
	t.Helper()
	v, err := Create(t.TempDir(), 1, maxSize)
	if err != nil {
		t.Fatal(err)
	}
	cf := &countingFile{file: v.dat}
	v.dat = cf
	t.Cleanup(func() { v.Close() })
	return v, cf
}

func putPhoto(t *testing.T, v *Volume, id uint64, cookie uint32) (full, thumb []byte) {
	t.Helper()
	full = []byte(fmt.Sprintf("full-image-bytes-%d-with-some-length", id))
	thumb = []byte(fmt.Sprintf("thumb-%d", id))
	if err := v.Put(id, cookie, Variant{needle.AltFull, full}, Variant{needle.AltThumb, thumb}); err != nil {
		t.Fatal(err)
	}
	return full, thumb
}

func TestPutGet(t *testing.T) {
	v, _ := newVolume(t, 0)
	full, thumb := putPhoto(t, v, 42, 7)

	for alt, want := range map[uint32][]byte{needle.AltFull: full, needle.AltThumb: thumb} {
		got, err := v.Get(42, alt, 7)
		if err != nil || !bytes.Equal(got, want) {
			t.Fatalf("alt %d: got %q err %v", alt, got, err)
		}
	}
	if _, err := v.Get(99, needle.AltFull, 7); !errors.Is(err, ErrNotFound) {
		t.Fatalf("unknown id: %v", err)
	}
}

// Done-when #1: a read costs exactly one disk operation.
func TestReadIsOneDiskOp(t *testing.T) {
	v, cf := newVolume(t, 0)
	for id := uint64(1); id <= 50; id++ {
		putPhoto(t, v, id, 1)
	}
	before := cf.reads.Load()
	for id := uint64(1); id <= 50; id++ {
		for _, alt := range []uint32{needle.AltFull, needle.AltThumb} {
			if _, err := v.Get(id, alt, 1); err != nil {
				t.Fatal(err)
			}
		}
	}
	if got := cf.reads.Load() - before; got != 100 {
		t.Fatalf("100 reads issued %d ReadAt calls, want 100", got)
	}
	if st := v.Stats(); st.Reads != 100 || st.DiskOps != 100 {
		t.Fatalf("counters: reads %d disk ops %d, want 100/100", st.Reads, st.DiskOps)
	}
	// A miss is answered from RAM: no disk op.
	v.Get(12345, needle.AltFull, 1)
	if got := cf.reads.Load() - before; got != 100 {
		t.Fatalf("miss touched the disk (%d reads)", got)
	}
}

// D9: one upload of two variants = one data write and one fsync.
func TestPutIsOneWriteOneSync(t *testing.T) {
	v, cf := newVolume(t, 0)
	putPhoto(t, v, 1, 1)
	if w, s := cf.writes.Load(), cf.syncs.Load(); w != 1 || s != 1 {
		t.Fatalf("put did %d writes and %d syncs, want 1 and 1", w, s)
	}
}

// Done-when #2: a deleted key returns not-found, and the delete is on disk.
func TestDelete(t *testing.T) {
	v, cf := newVolume(t, 0)
	putPhoto(t, v, 5, 3)
	putPhoto(t, v, 6, 3)
	e := v.index[Key{5, needle.AltFull}]

	if err := v.Delete(5); err != nil {
		t.Fatal(err)
	}
	if cf.syncs.Load() != 3 { // 2 puts + 1 delete covering both variants
		t.Fatalf("syncs = %d, want 3", cf.syncs.Load())
	}
	for _, alt := range []uint32{needle.AltFull, needle.AltThumb} {
		if _, err := v.Get(5, alt, 3); !errors.Is(err, ErrNotFound) {
			t.Fatalf("deleted alt %d: %v", alt, err)
		}
	}
	if _, err := v.Get(6, needle.AltFull, 3); err != nil {
		t.Fatalf("other photo affected: %v", err)
	}

	// Flag byte rewritten in place; the needle still passes its checksum (D1).
	n, err := needle.ReadAt(v.dat, e.Offset, e.Size)
	if err != nil || !n.Deleted() {
		t.Fatalf("on-disk needle: deleted=%v err=%v", n != nil && n.Deleted(), err)
	}

	// Idempotent, and unknown ids are reported.
	if err := v.Delete(5); err != nil {
		t.Fatalf("second delete: %v", err)
	}
	if err := v.Delete(777); !errors.Is(err, ErrNotFound) {
		t.Fatalf("delete unknown: %v", err)
	}
	if st := v.Stats(); st.LiveNeedles != 2 || st.DeletedBytes == 0 {
		t.Fatalf("stats after delete: %+v", st)
	}
}

// The .idx file holds one record per stored variant plus one per tombstone.
func TestIndexRecordsAppended(t *testing.T) {
	v, _ := newVolume(t, 0)
	putPhoto(t, v, 1, 1)
	putPhoto(t, v, 2, 1)
	v.Delete(1)

	raw, err := os.ReadFile(v.idxPath)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := needle.ParseSuperblock(raw, needle.IdxMagic); err != nil {
		t.Fatal(err)
	}
	body := raw[needle.SuperblockSize:]
	if len(body) != 6*needle.IndexRecordSize {
		t.Fatalf(".idx body %d bytes, want 6 records", len(body))
	}
	last, _ := needle.ParseIndexRecord(body[5*needle.IndexRecordSize:])
	if last.Key != 1 || last.Flags != needle.FlagDeleted {
		t.Fatalf("last record %+v, want tombstone for 1", last)
	}
}

func TestCookieMismatchIsNotFound(t *testing.T) {
	v, _ := newVolume(t, 0)
	putPhoto(t, v, 1, 1234)
	if _, err := v.Get(1, needle.AltFull, 9999); !errors.Is(err, ErrNotFound) {
		t.Fatalf("wrong cookie: %v", err)
	}
}

func TestOverwriteReturnsNewest(t *testing.T) {
	v, _ := newVolume(t, 0)
	putPhoto(t, v, 1, 1)
	if err := v.Put(1, 2, Variant{needle.AltFull, []byte("v2")}); err != nil {
		t.Fatal(err)
	}
	got, err := v.Get(1, needle.AltFull, 2)
	if err != nil || string(got) != "v2" {
		t.Fatalf("got %q %v", got, err)
	}
}

func TestVolumeFull(t *testing.T) {
	v, _ := newVolume(t, needle.SuperblockSize+200)
	if err := v.Put(1, 1, Variant{needle.AltFull, make([]byte, 100)}); err != nil {
		t.Fatal(err)
	}
	if err := v.Put(2, 1, Variant{needle.AltFull, make([]byte, 100)}); !errors.Is(err, ErrVolumeFull) {
		t.Fatalf("expected ErrVolumeFull, got %v", err)
	}
	if _, err := v.Get(1, needle.AltFull, 1); err != nil {
		t.Fatalf("existing data lost after full: %v", err)
	}
}

func TestCreateRefusesExistingFiles(t *testing.T) {
	dir := t.TempDir()
	v, err := Create(dir, 3, 0)
	if err != nil {
		t.Fatal(err)
	}
	v.Close()
	if _, err := Create(dir, 3, 0); !errors.Is(err, ErrExists) {
		t.Fatalf("expected ErrExists, got %v", err)
	}
}

func TestConcurrentPutGetDelete(t *testing.T) {
	v, _ := newVolume(t, 0)
	const writers, perWriter = 8, 50
	var wg sync.WaitGroup
	for w := 0; w < writers; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			for i := 0; i < perWriter; i++ {
				id := uint64(w*perWriter + i + 1)
				data := []byte(fmt.Sprintf("photo-%d", id))
				if err := v.Put(id, 1, Variant{needle.AltFull, data}); err != nil {
					t.Error(err)
					return
				}
				got, err := v.Get(id, needle.AltFull, 1)
				if err != nil || !bytes.Equal(got, data) {
					t.Errorf("id %d: got %q err %v", id, got, err)
					return
				}
				if id%5 == 0 {
					if err := v.Delete(id); err != nil {
						t.Error(err)
					}
				}
			}
		}(w)
	}
	wg.Wait()
	if st := v.Stats(); st.LiveNeedles != writers*perWriter*4/5 {
		t.Fatalf("live needles %d, want %d", st.LiveNeedles, writers*perWriter*4/5)
	}
}

func TestStoreGetOrCreate(t *testing.T) {
	s := NewStore(t.TempDir(), 0)
	defer s.Close()
	if _, err := s.Get(1); !errors.Is(err, ErrNotFound) {
		t.Fatal("volume should not exist yet")
	}
	v1, err := s.GetOrCreate(1)
	if err != nil {
		t.Fatal(err)
	}
	v1b, _ := s.GetOrCreate(1)
	if v1 != v1b {
		t.Fatal("GetOrCreate returned a different volume")
	}
	putPhoto(t, v1, 1, 1)
	v1.Get(1, needle.AltFull, 1)
	if r, d := s.Totals(); r != 1 || d != 1 {
		t.Fatalf("totals %d/%d", r, d)
	}
}
