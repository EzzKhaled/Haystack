package volume

import (
	"errors"
	"testing"
	"time"

	"haystack/store/needle"
)

func TestCompactReclaimsDeletedSpace(t *testing.T) {
	v, _ := newVolume(t, 0)
	fulls := map[uint64][]byte{}
	for id := uint64(1); id <= 20; id++ {
		fulls[id], _ = putPhoto(t, v, id, uint32(id))
	}
	for id := uint64(1); id <= 20; id += 2 {
		if err := v.Delete(id); err != nil {
			t.Fatal(err)
		}
	}
	before := v.Stats()

	res, err := v.Compact(nil)
	if err != nil {
		t.Fatal(err)
	}
	after := v.Stats()
	if res.SizeAfter >= res.SizeBefore || after.Size != res.SizeAfter || after.DeletedBytes != 0 {
		t.Fatalf("no space reclaimed: %+v before=%+v after=%+v", res, before, after)
	}
	if after.LiveNeedles != 20 {
		t.Fatalf("live needles %d, want 20", after.LiveNeedles)
	}
	for id := uint64(1); id <= 20; id++ {
		_, err := v.Get(id, needle.AltFull, uint32(id))
		if id%2 == 1 && !errors.Is(err, ErrNotFound) {
			t.Fatalf("deleted %d visible after compaction", id)
		}
		if id%2 == 0 {
			mustGet(t, v, id, needle.AltFull, uint32(id), fulls[id])
		}
	}

	// The compacted files recover correctly after a restart, and writes go on.
	nv, rep := reopen(t, v)
	if rep.TailNeedles != 0 || rep.IndexRecords != 20 {
		t.Fatalf("restart after compaction: %+v", rep)
	}
	mustGet(t, nv, 4, needle.AltFull, 4, fulls[4])
	f21, _ := putPhoto(t, nv, 21, 21)
	mustGet(t, nv, 21, needle.AltFull, 21, f21)
}

func TestCompactDropsOrphansButNotRecentPuts(t *testing.T) {
	v, _ := newVolume(t, 0)
	putPhoto(t, v, 1, 1) // in the directory
	putPhoto(t, v, 2, 2) // orphan, old
	putPhoto(t, v, 3, 3) // orphan, but just uploaded (directory commit in flight)
	v.recent[2] = time.Now().Add(-2 * RecentGrace)

	inDirectory := map[uint64]bool{1: true}
	res, err := v.Compact(func(id uint64) bool { return inDirectory[id] })
	if err != nil {
		t.Fatal(err)
	}
	if res.NeedlesDropped != 2 { // both variants of photo 2
		t.Fatalf("dropped %d, want 2", res.NeedlesDropped)
	}
	if _, err := v.Get(2, needle.AltFull, 2); !errors.Is(err, ErrNotFound) {
		t.Fatal("old orphan kept")
	}
	if _, err := v.Get(3, needle.AltFull, 3); err != nil {
		t.Fatalf("recent upload dropped: %v", err)
	}
}

// A delete that lands after a needle was copied but before the swap must
// not be lost (D5), even after a restart that rebuilds from the files.
func TestCompactKeepsRacingDelete(t *testing.T) {
	v, _ := newVolume(t, 0)
	putPhoto(t, v, 1, 1) // lowest offsets: copied first
	putPhoto(t, v, 2, 2)

	// After compaction's first copy-read (photo 1 full, still live), delete
	// photo 1. Step 2 holds no lock, so the delete goes through right away.
	hooked := &hookFile{file: v.dat}
	hooked.after = func() {
		if err := v.Delete(1); err != nil {
			t.Error(err)
		}
	}
	v.dat = hooked

	if _, err := v.Compact(nil); err != nil {
		t.Fatal(err)
	}
	if _, err := v.Get(1, needle.AltFull, 1); !errors.Is(err, ErrNotFound) {
		t.Fatal("racing delete lost")
	}
	nv, rep := reopen(t, v)
	if _, err := nv.Get(1, needle.AltFull, 1); !errors.Is(err, ErrNotFound) {
		t.Fatalf("racing delete lost after restart (%+v)", rep)
	}
	if _, err := nv.Get(2, needle.AltFull, 2); err != nil {
		t.Fatal(err)
	}
}

// hookFile runs after() once, right after the first ReadAt.
type hookFile struct {
	file
	after func()
	fired bool
}

func (h *hookFile) ReadAt(p []byte, off int64) (int, error) {
	n, err := h.file.ReadAt(p, off)
	if !h.fired && h.after != nil {
		h.fired = true
		h.after()
	}
	return n, err
}
