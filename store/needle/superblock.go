package needle

import (
	"encoding/binary"
	"errors"
	"fmt"
)

// Superblock constants. Both files of a volume start with a 16-byte
// superblock; the magic tells a .dat file from an .idx file, so the two can
// never be swapped by mistake.
const (
	SuperblockSize = 16 // Magic(4) Version(2) Reserved(2) VolumeID(8)

	DatMagic uint32 = 0x44595348 // "HSYD" — haystack data file
	IdxMagic uint32 = 0x49595348 // "HSYI" — haystack index file

	FormatVersion uint16 = 1
)

// ErrSuperblock is returned for a missing or invalid superblock.
var ErrSuperblock = errors.New("needle: invalid superblock")

// Superblock is the header of a .dat or .idx file.
type Superblock struct {
	Magic    uint32
	Version  uint16
	VolumeID uint64
}

// Marshal encodes the superblock into SuperblockSize bytes.
func (s Superblock) Marshal() []byte {
	b := make([]byte, SuperblockSize)
	binary.LittleEndian.PutUint32(b[0:4], s.Magic)
	binary.LittleEndian.PutUint16(b[4:6], s.Version)
	// b[6:8] reserved, zero
	binary.LittleEndian.PutUint64(b[8:16], s.VolumeID)
	return b
}

// ParseSuperblock decodes b and checks it has the expected magic and a
// supported version.
func ParseSuperblock(b []byte, wantMagic uint32) (Superblock, error) {
	if len(b) < SuperblockSize {
		return Superblock{}, fmt.Errorf("%w: short (%d bytes)", ErrSuperblock, len(b))
	}
	s := Superblock{
		Magic:    binary.LittleEndian.Uint32(b[0:4]),
		Version:  binary.LittleEndian.Uint16(b[4:6]),
		VolumeID: binary.LittleEndian.Uint64(b[8:16]),
	}
	if s.Magic != wantMagic {
		return Superblock{}, fmt.Errorf("%w: magic %#x, want %#x", ErrSuperblock, s.Magic, wantMagic)
	}
	if s.Version != FormatVersion {
		return Superblock{}, fmt.Errorf("%w: unsupported version %d", ErrSuperblock, s.Version)
	}
	return s, nil
}
