package needle

import (
	"encoding/binary"
	"errors"
)

// IndexRecordSize is the fixed length of one .idx record.
const IndexRecordSize = 25 // Key(8) AltKey(4) Flags(1) Offset(8) Size(4)

// ErrShortRecord is returned for a truncated .idx record.
var ErrShortRecord = errors.New("needle: short index record")

// IndexRecord is one entry of the .idx file. Records are only appended;
// on replay a later record for the same (Key, AltKey) overrides an earlier
// one, so a tombstone (Flags = FlagDeleted) wins.
type IndexRecord struct {
	Key    uint64
	AltKey uint32
	Flags  uint8
	Offset int64 // byte offset of the needle in the .dat file
	Size   uint32
}

// Marshal encodes the record into exactly IndexRecordSize bytes.
func (r IndexRecord) Marshal() []byte {
	b := make([]byte, IndexRecordSize)
	r.MarshalTo(b)
	return b
}

// MarshalTo encodes the record into b, which must be at least IndexRecordSize long.
func (r IndexRecord) MarshalTo(b []byte) {
	binary.LittleEndian.PutUint64(b[0:8], r.Key)
	binary.LittleEndian.PutUint32(b[8:12], r.AltKey)
	b[12] = r.Flags
	binary.LittleEndian.PutUint64(b[13:21], uint64(r.Offset))
	binary.LittleEndian.PutUint32(b[21:25], r.Size)
}

// ParseIndexRecord decodes one record.
func ParseIndexRecord(b []byte) (IndexRecord, error) {
	if len(b) < IndexRecordSize {
		return IndexRecord{}, ErrShortRecord
	}
	return IndexRecord{
		Key:    binary.LittleEndian.Uint64(b[0:8]),
		AltKey: binary.LittleEndian.Uint32(b[8:12]),
		Flags:  b[12],
		Offset: int64(binary.LittleEndian.Uint64(b[13:21])),
		Size:   binary.LittleEndian.Uint32(b[21:25]),
	}, nil
}
