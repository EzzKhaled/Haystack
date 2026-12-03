// Package directory is the app's view of the Haystack directory: which
// logical volume each photo lives on, its cookie and its deleted flag; the
// replicas of each volume; and the queue of repairs for replicas that
// missed a write or delete.
package directory

import (
	"context"
	"errors"
	"time"
)

// ErrNotFound means no such photo (or volume).
var ErrNotFound = errors.New("directory: not found")

// ErrNoWritableVolume means every volume is read-only.
var ErrNoWritableVolume = errors.New("directory: no writable volume")

// Photo is one directory row.
type Photo struct {
	ID       uint64 `json:"id"`
	VolumeID uint64 `json:"v"`
	Cookie   uint32 `json:"c"`
	Deleted  bool   `json:"d"`
}

// Volume is a logical volume and the stores that hold a replica of it.
type Volume struct {
	ID       uint64   `json:"id"`
	Replicas []string `json:"r"`
	ReadOnly bool     `json:"ro"`
}

// Repair operations.
const (
	OpPut    = "put"
	OpDelete = "delete"
)

// Repair is one write or delete a replica missed.
type Repair struct {
	ID        int64
	PhotoID   uint64
	VolumeID  uint64
	Store     string
	Op        string
	CreatedAt time.Time
}

// Directory is implemented by Postgres (production) and Memory (tests).
type Directory interface {
	GetPhoto(ctx context.Context, id uint64) (Photo, error)
	InsertPhoto(ctx context.Context, p Photo) error
	// MarkDeleted flips deleted=true and returns the photo. It returns
	// ErrNotFound if the photo does not exist or was already deleted.
	MarkDeleted(ctx context.Context, id uint64) (Photo, error)
	LiveIDs(ctx context.Context, volumeID uint64) ([]uint64, error)

	GetVolume(ctx context.Context, id uint64) (Volume, error)
	WritableVolume(ctx context.Context) (Volume, error)
	MarkVolumeReadOnly(ctx context.Context, id uint64) error

	AddRepair(ctx context.Context, r Repair) error
	PendingRepairs(ctx context.Context, limit int) ([]Repair, error)
	DeleteRepair(ctx context.Context, id int64) error

	Ping(ctx context.Context) error
}
