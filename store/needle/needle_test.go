package needle

import (
	"bytes"
	"errors"
	"os"
	"path/filepath"
	"testing"
)

func TestAlignedLen(t *testing.T) {
	for size := uint32(0); size < 64; size++ {
		got := AlignedLen(size)
		if got%Alignment != 0 {
			t.Fatalf("size %d: AlignedLen %d not 8-aligned", size, got)
		}
		min := int64(HeaderSize + FooterSize + int(size))
		if got < min || got >= min+Alignment {
			t.Fatalf("size %d: AlignedLen %d, want in [%d,%d)", size, got, min, min+Alignment)
		}
	}
}

func TestNeedleRoundTrip(t *testing.T) {
	data := []byte("webp bytes would go here")
	n := New(0xDEADBEEFCAFE, AltThumb, 0x1234, data)
	buf, err := n.Marshal()
	if err != nil {
		t.Fatal(err)
	}
	if int64(len(buf)) != AlignedLen(uint32(len(data))) {
		t.Fatalf("marshal length %d, want %d", len(buf), AlignedLen(uint32(len(data))))
	}
	got, err := Parse(buf)
	if err != nil {
		t.Fatal(err)
	}
	if got.Key != n.Key || got.AltKey != AltThumb || got.Cookie != 0x1234 || got.Deleted() || !bytes.Equal(got.Data, data) {
		t.Fatalf("round trip mismatch: %+v", got.Header)
	}
}

func TestEmptyData(t *testing.T) {
	buf, err := New(1, AltFull, 2, nil).Marshal()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := Parse(buf); err != nil {
		t.Fatal(err)
	}
}

// D1: flipping the Flags byte in place must not invalidate the checksum.
func TestDeleteFlagKeepsChecksumValid(t *testing.T) {
	buf, _ := New(7, AltFull, 9, []byte("photo")).Marshal()
	buf[FlagsOffset] = FlagDeleted
	got, err := Parse(buf)
	if err != nil {
		t.Fatalf("parse after in-place delete: %v", err)
	}
	if !got.Deleted() {
		t.Fatal("expected deleted flag")
	}
}

func TestCorruptionDetected(t *testing.T) {
	good, _ := New(7, AltFull, 9, []byte("photo-bytes")).Marshal()
	cases := map[string]struct {
		mutate func([]byte) []byte
		want   error
	}{
		"data byte":    {func(b []byte) []byte { b[HeaderSize] ^= 0xFF; return b }, ErrChecksum},
		"header magic": {func(b []byte) []byte { b[0] ^= 0xFF; return b }, ErrHeaderMagic},
		"footer magic": {func(b []byte) []byte { b[HeaderSize+11] ^= 0xFF; return b }, ErrFooterMagic},
		"torn needle":  {func(b []byte) []byte { return b[:HeaderSize+5] }, ErrShort},
		"torn header":  {func(b []byte) []byte { return b[:10] }, ErrShort},
		"huge size":    {func(b []byte) []byte { b[24] = 0xFF; return b }, ErrTooLarge},
	}
	for name, c := range cases {
		b := c.mutate(append([]byte(nil), good...))
		if _, err := Parse(b); !errors.Is(err, c.want) {
			t.Errorf("%s: got %v, want %v", name, err, c.want)
		}
	}
}

// Simulates a .dat file: superblock + two needles + a torn third needle,
// then reads with ReadAt (index known) and ScanAt (recovery).
func TestFileReadAndScan(t *testing.T) {
	path := filepath.Join(t.TempDir(), "haystack_1.dat")
	f, err := os.Create(path)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()

	f.Write(Superblock{Magic: DatMagic, Version: FormatVersion, VolumeID: 1}.Marshal())
	needles := []*Needle{New(1, AltFull, 11, []byte("full-1")), New(1, AltThumb, 11, []byte("t1"))}
	var offsets []int64
	off := int64(SuperblockSize)
	for _, n := range needles {
		b, _ := n.Marshal()
		f.Write(b)
		offsets = append(offsets, off)
		off += int64(len(b))
	}
	torn, _ := New(2, AltFull, 22, []byte("never finished")).Marshal()
	f.Write(torn[:len(torn)-6])
	st, _ := f.Stat()

	// Indexed read: one ReadAt per needle.
	for i, n := range needles {
		got, err := ReadAt(f, offsets[i], n.Size)
		if err != nil || !bytes.Equal(got.Data, n.Data) {
			t.Fatalf("ReadAt needle %d: %v", i, err)
		}
	}

	// Recovery scan from the start of the data region.
	pos, count := int64(SuperblockSize), 0
	for {
		n, err := ScanAt(f, pos, st.Size())
		if err != nil {
			if !errors.Is(err, ErrShort) {
				t.Fatalf("scan: unexpected %v", err)
			}
			break
		}
		count++
		pos += n.Len()
	}
	if count != 2 || pos != off {
		t.Fatalf("scan found %d needles ending at %d, want 2 ending at %d (torn tail start)", count, pos, off)
	}
}

func TestIndexRecordRoundTrip(t *testing.T) {
	r := IndexRecord{Key: 1<<63 + 5, AltKey: AltThumb, Flags: FlagDeleted, Offset: 1 << 40, Size: 12345}
	b := r.Marshal()
	if len(b) != IndexRecordSize {
		t.Fatalf("len %d", len(b))
	}
	got, err := ParseIndexRecord(b)
	if err != nil || got != r {
		t.Fatalf("got %+v err %v, want %+v", got, err, r)
	}
	if _, err := ParseIndexRecord(b[:24]); !errors.Is(err, ErrShortRecord) {
		t.Fatalf("short record: %v", err)
	}
}

func TestSuperblock(t *testing.T) {
	sb := Superblock{Magic: IdxMagic, Version: FormatVersion, VolumeID: 42}
	got, err := ParseSuperblock(sb.Marshal(), IdxMagic)
	if err != nil || got != sb {
		t.Fatalf("got %+v err %v", got, err)
	}
	if _, err := ParseSuperblock(sb.Marshal(), DatMagic); !errors.Is(err, ErrSuperblock) {
		t.Fatal("idx superblock accepted as dat")
	}
	if _, err := ParseSuperblock(sb.Marshal()[:8], IdxMagic); !errors.Is(err, ErrSuperblock) {
		t.Fatal("short superblock accepted")
	}
}
