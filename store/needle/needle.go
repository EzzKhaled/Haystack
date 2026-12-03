// Package needle implements the on-disk formats of a Haystack store volume:
// the 16-byte superblock shared by .dat and .idx files, the needle records
// appended to the .dat file, and the fixed 25-byte .idx records.
//
// All integers are little-endian. See docs/arch.md §2 for the layout tables.
package needle

import (
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
)

// Needle layout constants.
const (
	HeaderMagic uint32 = 0x4E45454E // "NEEN" — start-of-needle marker
	FooterMagic uint32 = 0x454E4446 // "FDNE" — end-of-needle marker

	HeaderSize = 25 // HeaderMagic(4) Cookie(4) Key(8) AltKey(4) Flags(1) Size(4)
	FooterSize = 8  // FooterMagic(4) Checksum(4)
	Alignment  = 8

	// FlagsOffset is the byte offset of the Flags field inside a needle.
	// A delete rewrites this single byte in place (pwrite at Offset+FlagsOffset).
	FlagsOffset = 20

	// MaxDataSize bounds Size so a corrupt header can never trigger a huge
	// allocation during recovery. Photos in this lab are far smaller.
	MaxDataSize = 64 << 20
)

// Flag values.
const (
	FlagLive    uint8 = 0x00
	FlagDeleted uint8 = 0x01
)

// AltKey values: the two stored variants of a photo.
const (
	AltFull  uint32 = 0
	AltThumb uint32 = 1
)

// Errors returned while decoding a needle.
var (
	ErrShort       = errors.New("needle: buffer shorter than needle (torn write?)")
	ErrHeaderMagic = errors.New("needle: bad header magic")
	ErrFooterMagic = errors.New("needle: bad footer magic")
	ErrChecksum    = errors.New("needle: checksum mismatch")
	ErrTooLarge    = errors.New("needle: data size exceeds MaxDataSize")
)

var crcTable = crc32.MakeTable(crc32.IEEE)

// Checksum is CRC32 (IEEE) over the data bytes only. Flags is deliberately
// excluded so an in-place delete never invalidates the checksum (D1).
func Checksum(data []byte) uint32 { return crc32.Checksum(data, crcTable) }

// AlignedLen is the total on-disk length of a needle with the given data
// size: header + data + footer, rounded up to a multiple of 8.
func AlignedLen(size uint32) int64 {
	n := int64(HeaderSize) + int64(size) + int64(FooterSize)
	return (n + Alignment - 1) / Alignment * Alignment
}

// Header is the fixed-size prefix of a needle.
type Header struct {
	Cookie uint32
	Key    uint64
	AltKey uint32
	Flags  uint8
	Size   uint32
}

// Needle is one stored photo variant.
type Needle struct {
	Header
	Data []byte
}

// New builds a live needle for the given photo variant.
func New(key uint64, altKey, cookie uint32, data []byte) *Needle {
	return &Needle{
		Header: Header{Cookie: cookie, Key: key, AltKey: altKey, Flags: FlagLive, Size: uint32(len(data))},
		Data:   data,
	}
}

// Deleted reports whether the needle carries the delete flag.
func (h Header) Deleted() bool { return h.Flags&FlagDeleted != 0 }

// Len is the aligned on-disk length of this needle.
func (h Header) Len() int64 { return AlignedLen(h.Size) }

// Marshal encodes the needle, including zero padding, ready to append.
func (n *Needle) Marshal() ([]byte, error) {
	if len(n.Data) > MaxDataSize {
		return nil, ErrTooLarge
	}
	n.Size = uint32(len(n.Data))
	buf := make([]byte, AlignedLen(n.Size)) // padding bytes stay zero
	putHeader(buf, n.Header)
	copy(buf[HeaderSize:], n.Data)
	f := buf[HeaderSize+len(n.Data):]
	binary.LittleEndian.PutUint32(f[0:4], FooterMagic)
	binary.LittleEndian.PutUint32(f[4:8], Checksum(n.Data))
	return buf, nil
}

func putHeader(b []byte, h Header) {
	binary.LittleEndian.PutUint32(b[0:4], HeaderMagic)
	binary.LittleEndian.PutUint32(b[4:8], h.Cookie)
	binary.LittleEndian.PutUint64(b[8:16], h.Key)
	binary.LittleEndian.PutUint32(b[16:20], h.AltKey)
	b[FlagsOffset] = h.Flags
	binary.LittleEndian.PutUint32(b[21:25], h.Size)
}

// ParseHeader decodes and sanity-checks a needle header.
func ParseHeader(b []byte) (Header, error) {
	if len(b) < HeaderSize {
		return Header{}, ErrShort
	}
	if binary.LittleEndian.Uint32(b[0:4]) != HeaderMagic {
		return Header{}, ErrHeaderMagic
	}
	h := Header{
		Cookie: binary.LittleEndian.Uint32(b[4:8]),
		Key:    binary.LittleEndian.Uint64(b[8:16]),
		AltKey: binary.LittleEndian.Uint32(b[16:20]),
		Flags:  b[FlagsOffset],
		Size:   binary.LittleEndian.Uint32(b[21:25]),
	}
	if h.Size > MaxDataSize {
		return Header{}, ErrTooLarge
	}
	return h, nil
}

// Parse decodes a whole needle from b (which must hold at least the
// header, data and footer) and verifies both magics and the checksum.
// The returned Data aliases b.
func Parse(b []byte) (*Needle, error) {
	h, err := ParseHeader(b)
	if err != nil {
		return nil, err
	}
	end := HeaderSize + int(h.Size)
	if len(b) < end+FooterSize {
		return nil, ErrShort
	}
	data := b[HeaderSize:end]
	if binary.LittleEndian.Uint32(b[end:end+4]) != FooterMagic {
		return nil, ErrFooterMagic
	}
	if binary.LittleEndian.Uint32(b[end+4:end+8]) != Checksum(data) {
		return nil, ErrChecksum
	}
	return &Needle{Header: h, Data: data}, nil
}

// ReadAt reads the needle at off with exactly ONE ReadAt (one disk
// operation), using the size known from the in-memory index.
func ReadAt(r io.ReaderAt, off int64, size uint32) (*Needle, error) {
	if size > MaxDataSize {
		return nil, ErrTooLarge
	}
	buf := make([]byte, AlignedLen(size))
	if _, err := r.ReadAt(buf, off); err != nil {
		if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
			return nil, ErrShort
		}
		return nil, fmt.Errorf("needle: read at %d: %w", off, err)
	}
	n, err := Parse(buf)
	if err != nil {
		return nil, err
	}
	if n.Size != size {
		return nil, fmt.Errorf("needle: size mismatch at %d: index %d, disk %d", off, size, n.Size)
	}
	return n, nil
}

// ScanAt reads the needle starting at off when its size is unknown (startup
// recovery and compaction). It costs two reads: header, then the rest.
// fileSize bounds the read so a torn tail is reported as ErrShort.
func ScanAt(r io.ReaderAt, off, fileSize int64) (*Needle, error) {
	if fileSize-off < HeaderSize {
		return nil, ErrShort
	}
	hb := make([]byte, HeaderSize)
	if _, err := r.ReadAt(hb, off); err != nil {
		return nil, ErrShort
	}
	h, err := ParseHeader(hb)
	if err != nil {
		return nil, err
	}
	if fileSize-off < h.Len() {
		return nil, ErrShort
	}
	return ReadAt(r, off, h.Size)
}
