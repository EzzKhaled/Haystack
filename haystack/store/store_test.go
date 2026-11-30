package main

import (
	"bytes"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"testing"
)

func mk(t *testing.T, maxVol int64) (*Store, string) {
	dir := t.TempDir()
	s, err := Open(dir, maxVol, false)
	if err != nil {
		t.Fatal(err)
	}
	return s, dir
}

func TestPutGetDeleteAndOneDiskOp(t *testing.T) {
	s, _ := mk(t, 1<<20)
	if err := s.Put("a_full", []byte("hello")); err != nil {
		t.Fatal(err)
	}
	got, err := s.Get("a_full")
	if err != nil || string(got) != "hello" {
		t.Fatalf("get: %q %v", got, err)
	}
	if s.DiskReads.Load() != 1 {
		t.Fatalf("a read must cost exactly one disk op, got %d", s.DiskReads.Load())
	}
	if _, err := s.Get("zzz"); err != ErrNotFound {
		t.Fatal("expected not found")
	}
	if s.DiskReads.Load() != 1 {
		t.Fatal("a miss must cost zero disk ops")
	}
	s.Delete("a_full")
	if _, err := s.Get("a_full"); err != ErrNotFound {
		t.Fatal("deleted key still readable")
	}
}

func TestRebuildKeepsLiveAndDeleted(t *testing.T) {
	s, dir := mk(t, 4096) // tiny volumes force rolling
	for i := 0; i < 200; i++ {
		s.Put(fmt.Sprintf("k%d", i), bytes.Repeat([]byte{byte(i)}, 300))
	}
	for i := 0; i < 200; i += 2 {
		s.Delete(fmt.Sprintf("k%d", i))
	}
	s.Put("k1", []byte("overwritten"))
	if s.Stats().Volumes < 5 {
		t.Fatal("expected several volumes")
	}
	r, err := Open(dir, 4096, false)
	if err != nil {
		t.Fatal(err)
	}
	if r.Stats().Keys != 100 {
		t.Fatalf("keys after rebuild = %d, want 100", r.Stats().Keys)
	}
	if _, err := r.Get("k2"); err != ErrNotFound {
		t.Fatal("deleted key resurrected after rebuild")
	}
	if g, _ := r.Get("k1"); string(g) != "overwritten" {
		t.Fatal("overwrite lost")
	}
	if g, _ := r.Get("k3"); !bytes.Equal(g, bytes.Repeat([]byte{3}, 300)) {
		t.Fatal("data mismatch")
	}
}

func TestTornTailIsTruncated(t *testing.T) {
	s, dir := mk(t, 1<<20)
	s.Put("good", []byte("data"))
	s.Put("bad", bytes.Repeat([]byte("x"), 1000))
	vol := filepath.Join(dir, "vols", volName(0))
	st, _ := os.Stat(vol)
	os.Truncate(vol, st.Size()-500) // simulate crash mid-append
	r, err := Open(dir, 1<<20, false)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := r.Get("good"); err != nil {
		t.Fatal("good needle lost")
	}
	if _, err := r.Get("bad"); err != ErrNotFound {
		t.Fatal("torn needle should be dropped")
	}
	if err := r.Put("after", []byte("ok")); err != nil {
		t.Fatal(err)
	}
	r2, _ := Open(dir, 1<<20, false)
	if _, err := r2.Get("after"); err != nil {
		t.Fatal("append after truncation broken")
	}
}

func TestCompactionReclaimsSpaceAndSurvivesRestart(t *testing.T) {
	s, dir := mk(t, 8192)
	for i := 0; i < 100; i++ {
		s.Put(fmt.Sprintf("k%d", i), bytes.Repeat([]byte{1}, 500))
	}
	for i := 0; i < 80; i++ {
		s.Delete(fmt.Sprintf("k%d", i))
	}
	before := s.Stats().TotalBytes
	n, err := s.Compact()
	if err != nil || n <= 0 {
		t.Fatalf("compact: %d %v", n, err)
	}
	st := s.Stats()
	if st.TotalBytes >= before/3 || st.GarbageRatio != 0 || st.Keys != 20 {
		t.Fatalf("unexpected stats after compaction: %+v (before %d)", st, before)
	}
	if _, err := s.Get("k90"); err != nil {
		t.Fatal(err)
	}
	if err := s.Put("new", []byte("n")); err != nil {
		t.Fatal(err)
	}
	r, _ := Open(dir, 8192, false)
	if r.Stats().Keys != 21 {
		t.Fatalf("keys after restart = %d", r.Stats().Keys)
	}
	if _, err := r.Get("k5"); err != ErrNotFound {
		t.Fatal("deleted key resurrected after compaction+restart")
	}
}

func TestInterruptedCompactionRecovery(t *testing.T) {
	s, dir := mk(t, 1<<20)
	s.Put("a", []byte("1"))
	// incomplete vols.new (no COMPLETE marker) must be discarded
	os.MkdirAll(filepath.Join(dir, "vols.new"), 0o755)
	os.WriteFile(filepath.Join(dir, "vols.new", volName(0)), []byte("garbage"), 0o644)
	r, err := Open(dir, 1<<20, false)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := r.Get("a"); err != nil {
		t.Fatal("lost data after interrupted compaction")
	}
}

func TestConcurrentReadWriteCompact(t *testing.T) {
	s, _ := mk(t, 16384)
	var wg sync.WaitGroup
	for w := 0; w < 4; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			for i := 0; i < 200; i++ {
				k := fmt.Sprintf("w%d-%d", w, i)
				s.Put(k, []byte(k))
				if g, err := s.Get(k); err != nil || string(g) != k {
					t.Errorf("read-your-write failed for %s", k)
				}
				if i%3 == 0 {
					s.Delete(k)
				}
			}
		}(w)
	}
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := 0; i < 5; i++ {
			if _, err := s.Compact(); err != nil {
				t.Error(err)
			}
		}
	}()
	wg.Wait()
}
