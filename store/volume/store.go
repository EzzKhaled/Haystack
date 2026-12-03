package volume

import (
	"errors"
	"sync"
)

// Store manages all volumes of one store node, keyed by volume id.
type Store struct {
	dir     string
	maxSize int64

	mu      sync.RWMutex
	volumes map[uint64]*Volume
}

// NewStore returns a store rooted at dir. Call Load to open the volumes that
// already exist on disk.
func NewStore(dir string, maxVolumeSize int64) *Store {
	return &Store{dir: dir, maxSize: maxVolumeSize, volumes: make(map[uint64]*Volume)}
}

// Get returns an open volume, or ErrNotFound if this node does not have it.
func (s *Store) Get(vid uint64) (*Volume, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if v, ok := s.volumes[vid]; ok {
		return v, nil
	}
	return nil, ErrNotFound
}

// GetOrCreate returns volume vid, creating its files on first write (D7).
func (s *Store) GetOrCreate(vid uint64) (*Volume, error) {
	if v, err := s.Get(vid); err == nil {
		return v, nil
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if v, ok := s.volumes[vid]; ok {
		return v, nil
	}
	v, err := Create(s.dir, vid, s.maxSize)
	if errors.Is(err, ErrExists) {
		v, _, err = Open(s.dir, vid, s.maxSize) // files exist but were not loaded
	}
	if err != nil {
		return nil, err
	}
	s.volumes[vid] = v
	return v, nil
}

// Add registers an already-open volume (used by recovery).
func (s *Store) Add(v *Volume) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.volumes[v.ID()] = v
}

// Volumes returns all open volumes.
func (s *Store) Volumes() []*Volume {
	s.mu.RLock()
	defer s.mu.RUnlock()
	out := make([]*Volume, 0, len(s.volumes))
	for _, v := range s.volumes {
		out = append(out, v)
	}
	return out
}

// Totals sums the read and disk-op counters over all volumes, for the
// haystack_store_reads_total / haystack_store_disk_ops_total metrics.
func (s *Store) Totals() (reads, diskOps uint64) {
	for _, v := range s.Volumes() {
		st := v.Stats()
		reads += st.Reads
		diskOps += st.DiskOps
	}
	return reads, diskOps
}

// Close closes every volume.
func (s *Store) Close() error {
	var errs []error
	for _, v := range s.Volumes() {
		errs = append(errs, v.Close())
	}
	return errors.Join(errs...)
}
