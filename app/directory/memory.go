package directory

import (
	"context"
	"sort"
	"sync"
	"time"
)

// Memory is an in-process Directory with the same semantics as Postgres.
// It is used by tests and for running the app without a database.
type Memory struct {
	mu      sync.Mutex
	photos  map[uint64]Photo
	volumes map[uint64]Volume
	repairs map[int64]Repair
	nextID  int64
	Down    bool // when true every call fails, to simulate an outage
}

// NewMemory returns a directory with the given volumes.
func NewMemory(vols ...Volume) *Memory {
	m := &Memory{photos: map[uint64]Photo{}, volumes: map[uint64]Volume{}, repairs: map[int64]Repair{}}
	for _, v := range vols {
		m.volumes[v.ID] = v
	}
	return m
}

type downErr struct{}

func (downErr) Error() string { return "directory: unavailable" }

func (m *Memory) lock() error {
	m.mu.Lock()
	if m.Down {
		m.mu.Unlock()
		return downErr{}
	}
	return nil
}

func (m *Memory) Ping(context.Context) error {
	if err := m.lock(); err != nil {
		return err
	}
	m.mu.Unlock()
	return nil
}

func (m *Memory) GetPhoto(_ context.Context, id uint64) (Photo, error) {
	if err := m.lock(); err != nil {
		return Photo{}, err
	}
	defer m.mu.Unlock()
	p, ok := m.photos[id]
	if !ok {
		return Photo{}, ErrNotFound
	}
	return p, nil
}

func (m *Memory) InsertPhoto(_ context.Context, p Photo) error {
	if err := m.lock(); err != nil {
		return err
	}
	defer m.mu.Unlock()
	m.photos[p.ID] = p
	return nil
}

func (m *Memory) MarkDeleted(_ context.Context, id uint64) (Photo, error) {
	if err := m.lock(); err != nil {
		return Photo{}, err
	}
	defer m.mu.Unlock()
	p, ok := m.photos[id]
	if !ok || p.Deleted {
		return Photo{}, ErrNotFound
	}
	p.Deleted = true
	m.photos[id] = p
	return p, nil
}

func (m *Memory) LiveIDs(_ context.Context, vid uint64) ([]uint64, error) {
	if err := m.lock(); err != nil {
		return nil, err
	}
	defer m.mu.Unlock()
	var ids []uint64
	for _, p := range m.photos {
		if p.VolumeID == vid && !p.Deleted {
			ids = append(ids, p.ID)
		}
	}
	return ids, nil
}

func (m *Memory) GetVolume(_ context.Context, id uint64) (Volume, error) {
	if err := m.lock(); err != nil {
		return Volume{}, err
	}
	defer m.mu.Unlock()
	v, ok := m.volumes[id]
	if !ok {
		return Volume{}, ErrNotFound
	}
	return v, nil
}

func (m *Memory) WritableVolume(context.Context) (Volume, error) {
	if err := m.lock(); err != nil {
		return Volume{}, err
	}
	defer m.mu.Unlock()
	var ids []uint64
	for id, v := range m.volumes {
		if !v.ReadOnly {
			ids = append(ids, id)
		}
	}
	if len(ids) == 0 {
		return Volume{}, ErrNoWritableVolume
	}
	sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })
	return m.volumes[ids[0]], nil
}

func (m *Memory) MarkVolumeReadOnly(_ context.Context, id uint64) error {
	if err := m.lock(); err != nil {
		return err
	}
	defer m.mu.Unlock()
	v := m.volumes[id]
	v.ReadOnly = true
	m.volumes[id] = v
	return nil
}

func (m *Memory) AddRepair(_ context.Context, r Repair) error {
	if err := m.lock(); err != nil {
		return err
	}
	defer m.mu.Unlock()
	for _, e := range m.repairs {
		if e.PhotoID == r.PhotoID && e.Store == r.Store && e.Op == r.Op {
			return nil
		}
	}
	m.nextID++
	r.ID, r.CreatedAt = m.nextID, time.Now()
	m.repairs[r.ID] = r
	return nil
}

func (m *Memory) PendingRepairs(_ context.Context, limit int) ([]Repair, error) {
	if err := m.lock(); err != nil {
		return nil, err
	}
	defer m.mu.Unlock()
	out := make([]Repair, 0, len(m.repairs))
	for _, r := range m.repairs {
		out = append(out, r)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].ID < out[j].ID })
	if len(out) > limit {
		out = out[:limit]
	}
	return out, nil
}

func (m *Memory) DeleteRepair(_ context.Context, id int64) error {
	if err := m.lock(); err != nil {
		return err
	}
	defer m.mu.Unlock()
	delete(m.repairs, id)
	return nil
}
