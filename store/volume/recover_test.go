package volume

import (
	"bytes"
	"errors"
	"os"
	"testing"

	"haystack/store/needle"
)

// reopen closes v and opens it again from disk, like a store restart.
func reopen(t *testing.T, v *Volume) (*Volume, RecoveryReport) {
	t.Helper()
	dir := dirOf(v)
	if err := v.Close(); err != nil {
		t.Fatal(err)
	}
	nv, rep, err := Open(dir, v.id, v.maxSize)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { nv.Close() })
	return nv, rep
}

func dirOf(v *Volume) string { return v.datPath[:len(v.datPath)-len("/haystack_1.dat")] }

func mustGet(t *testing.T, v *Volume, id uint64, alt uint32, cookie uint32, want []byte) {
	t.Helper()
	got, err := v.Get(id, alt, cookie)
	if err != nil || !bytes.Equal(got, want) {
		t.Fatalf("Get(%d,%d): got %q err %v, want %q", id, alt, got, err, want)
	}
}

func TestRestartKeepsPhotosAndDeletes(t *testing.T) {
	v, _ := newVolume(t, 0)
	full1, thumb1 := putPhoto(t, v, 1, 11)
	putPhoto(t, v, 2, 22)
	full3, _ := putPhoto(t, v, 3, 33)
	if err := v.Delete(2); err != nil {
		t.Fatal(err)
	}

	nv, rep := reopen(t, v)
	if rep.IndexRecords != 8 || rep.TailNeedles != 0 || rep.IndexRebuilt {
		t.Fatalf("unexpected report %+v", rep)
	}
	mustGet(t, nv, 1, needle.AltFull, 11, full1)
	mustGet(t, nv, 1, needle.AltThumb, 11, thumb1)
	mustGet(t, nv, 3, needle.AltFull, 33, full3)
	if _, err := nv.Get(2, needle.AltFull, 22); !errors.Is(err, ErrNotFound) {
		t.Fatalf("deleted photo came back after restart: %v", err)
	}
	// New writes after recovery go to the end and survive another restart.
	full4, _ := putPhoto(t, nv, 4, 44)
	nv2, _ := reopen(t, nv)
	mustGet(t, nv2, 4, needle.AltFull, 44, full4)
	mustGet(t, nv2, 1, needle.AltFull, 11, full1)
}

// Crash after the .dat append+fsync but before the .idx records were written:
// the tail scan must re-index those needles.
func TestRecoverNeedlesMissingFromIndex(t *testing.T) {
	v, _ := newVolume(t, 0)
	putPhoto(t, v, 1, 1)
	idxEndBefore := v.idxEnd
	full2, thumb2 := putPhoto(t, v, 2, 2)
	full3, _ := putPhoto(t, v, 3, 3)
	if err := os.Truncate(v.idxPath, idxEndBefore); err != nil { // lose the last 4 records
		t.Fatal(err)
	}

	nv, rep := reopen(t, v)
	if rep.TailNeedles != 4 {
		t.Fatalf("tail needles %d, want 4 (%+v)", rep.TailNeedles, rep)
	}
	mustGet(t, nv, 2, needle.AltFull, 2, full2)
	mustGet(t, nv, 2, needle.AltThumb, 2, thumb2)
	mustGet(t, nv, 3, needle.AltFull, 3, full3)

	// The recovered records were written back, so the next restart needs no scan.
	nv2, rep2 := reopen(t, nv)
	if rep2.TailNeedles != 0 || rep2.IndexRecords != 6 {
		t.Fatalf("second restart: %+v", rep2)
	}
	mustGet(t, nv2, 3, needle.AltFull, 3, full3)
}

// Crash in the middle of a .dat append: the torn needle is truncated away.
func TestRecoverTornDatTail(t *testing.T) {
	v, _ := newVolume(t, 0)
	full1, _ := putPhoto(t, v, 1, 1)
	goodEnd := v.end
	torn, _ := needle.New(9, needle.AltFull, 9, bytes.Repeat([]byte("x"), 500)).Marshal()
	f, _ := os.OpenFile(v.datPath, os.O_WRONLY, 0)
	f.WriteAt(torn[:300], goodEnd)
	f.Close()

	nv, rep := reopen(t, v)
	if rep.TruncatedDat != 300 {
		t.Fatalf("truncated %d bytes, want 300", rep.TruncatedDat)
	}
	if st, _ := os.Stat(nv.datPath); st.Size() != goodEnd {
		t.Fatalf(".dat size %d, want %d", st.Size(), goodEnd)
	}
	mustGet(t, nv, 1, needle.AltFull, 1, full1)
	if _, err := nv.Get(9, needle.AltFull, 9); !errors.Is(err, ErrNotFound) {
		t.Fatal("torn needle visible")
	}
	full2, _ := putPhoto(t, nv, 2, 2) // appends cleanly where the torn one was
	mustGet(t, nv, 2, needle.AltFull, 2, full2)
}

func TestRecoverPartialIndexRecord(t *testing.T) {
	v, _ := newVolume(t, 0)
	full1, _ := putPhoto(t, v, 1, 1)
	f, _ := os.OpenFile(v.idxPath, os.O_WRONLY|os.O_APPEND, 0)
	f.Write([]byte{1, 2, 3, 4, 5, 6, 7}) // half a record
	f.Close()

	nv, rep := reopen(t, v)
	if rep.TruncatedIdx != 7 {
		t.Fatalf("truncated idx %d, want 7", rep.TruncatedIdx)
	}
	mustGet(t, nv, 1, needle.AltFull, 1, full1)
}

// No .idx at all: everything is rebuilt from the .dat file, and deletes
// survive because the delete flag is written into the needle itself.
func TestRecoverWithoutIndex(t *testing.T) {
	v, _ := newVolume(t, 0)
	full1, _ := putPhoto(t, v, 1, 1)
	putPhoto(t, v, 2, 2)
	v.Delete(2)
	os.Remove(v.idxPath)

	nv, rep := reopen(t, v)
	if !rep.IndexRebuilt || rep.TailNeedles != 4 {
		t.Fatalf("report %+v", rep)
	}
	mustGet(t, nv, 1, needle.AltFull, 1, full1)
	if _, err := nv.Get(2, needle.AltFull, 2); !errors.Is(err, ErrNotFound) {
		t.Fatal("deleted photo came back after index rebuild")
	}
	if st := nv.Stats(); st.LiveNeedles != 2 || st.DeletedBytes == 0 {
		t.Fatalf("stats %+v", st)
	}
}

func TestOpenRejectsBadSuperblock(t *testing.T) {
	v, _ := newVolume(t, 0)
	v.Close()
	f, _ := os.OpenFile(v.datPath, os.O_WRONLY, 0)
	f.WriteAt([]byte("JUNK"), 0)
	f.Close()
	if _, _, err := Open(dirOf(v), 1, 0); !errors.Is(err, needle.ErrSuperblock) {
		t.Fatalf("expected ErrSuperblock, got %v", err)
	}
}

func TestStoreLoad(t *testing.T) {
	dir := t.TempDir()
	s := NewStore(dir, 0)
	for _, vid := range []uint64{1, 2} {
		v, err := s.GetOrCreate(vid)
		if err != nil {
			t.Fatal(err)
		}
		putPhoto(t, v, vid*100, 5)
	}
	s.Close()
	os.WriteFile(dir+"/haystack_1.dat.new", []byte("leftover"), 0o644)

	s2 := NewStore(dir, 0)
	defer s2.Close()
	if err := s2.Load(); err != nil {
		t.Fatal(err)
	}
	if len(s2.Volumes()) != 2 {
		t.Fatalf("loaded %d volumes", len(s2.Volumes()))
	}
	v2, _ := s2.Get(2)
	if _, err := v2.Get(200, needle.AltFull, 5); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(dir + "/haystack_1.dat.new"); !os.IsNotExist(err) {
		t.Fatal("compaction leftover not removed")
	}
}
