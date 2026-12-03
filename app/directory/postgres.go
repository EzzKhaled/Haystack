package directory

import (
	"context"
	"errors"
	"fmt"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// Postgres is the production directory (schema in directory/init.sql).
type Postgres struct {
	pool *pgxpool.Pool
}

// NewPostgres connects to the directory database.
func NewPostgres(ctx context.Context, url string) (*Postgres, error) {
	cfg, err := pgxpool.ParseConfig(url)
	if err != nil {
		return nil, err
	}
	cfg.MaxConns = 16
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		return nil, err
	}
	return &Postgres{pool: pool}, nil
}

// Close closes the pool.
func (p *Postgres) Close() { p.pool.Close() }

func (p *Postgres) Ping(ctx context.Context) error { return p.pool.Ping(ctx) }

func (p *Postgres) GetPhoto(ctx context.Context, id uint64) (Photo, error) {
	var ph Photo
	var vid, cookie int64
	err := p.pool.QueryRow(ctx,
		`SELECT volume_id, cookie, deleted FROM photos WHERE id = $1`, int64(id)).
		Scan(&vid, &cookie, &ph.Deleted)
	if errors.Is(err, pgx.ErrNoRows) {
		return Photo{}, ErrNotFound
	}
	if err != nil {
		return Photo{}, err
	}
	ph.ID, ph.VolumeID, ph.Cookie = id, uint64(vid), uint32(cookie)
	return ph, nil
}

func (p *Postgres) InsertPhoto(ctx context.Context, ph Photo) error {
	_, err := p.pool.Exec(ctx,
		`INSERT INTO photos (id, volume_id, cookie, deleted) VALUES ($1, $2, $3, $4)`,
		int64(ph.ID), int64(ph.VolumeID), int64(ph.Cookie), ph.Deleted)
	return err
}

func (p *Postgres) MarkDeleted(ctx context.Context, id uint64) (Photo, error) {
	var vid, cookie int64
	err := p.pool.QueryRow(ctx,
		`UPDATE photos SET deleted = TRUE WHERE id = $1 AND NOT deleted RETURNING volume_id, cookie`,
		int64(id)).Scan(&vid, &cookie)
	if errors.Is(err, pgx.ErrNoRows) {
		return Photo{}, ErrNotFound
	}
	if err != nil {
		return Photo{}, err
	}
	return Photo{ID: id, VolumeID: uint64(vid), Cookie: uint32(cookie), Deleted: true}, nil
}

func (p *Postgres) LiveIDs(ctx context.Context, volumeID uint64) ([]uint64, error) {
	rows, err := p.pool.Query(ctx,
		`SELECT id FROM photos WHERE volume_id = $1 AND NOT deleted`, int64(volumeID))
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var ids []uint64
	for rows.Next() {
		var id int64
		if err := rows.Scan(&id); err != nil {
			return nil, err
		}
		ids = append(ids, uint64(id))
	}
	return ids, rows.Err()
}

func (p *Postgres) GetVolume(ctx context.Context, id uint64) (Volume, error) {
	v := Volume{ID: id}
	err := p.pool.QueryRow(ctx,
		`SELECT replicas, read_only FROM volumes WHERE volume_id = $1`, int64(id)).
		Scan(&v.Replicas, &v.ReadOnly)
	if errors.Is(err, pgx.ErrNoRows) {
		return Volume{}, ErrNotFound
	}
	return v, err
}

func (p *Postgres) WritableVolume(ctx context.Context) (Volume, error) {
	var v Volume
	var id int64
	err := p.pool.QueryRow(ctx,
		`SELECT volume_id, replicas FROM volumes WHERE NOT read_only ORDER BY volume_id LIMIT 1`).
		Scan(&id, &v.Replicas)
	if errors.Is(err, pgx.ErrNoRows) {
		return Volume{}, ErrNoWritableVolume
	}
	v.ID = uint64(id)
	return v, err
}

func (p *Postgres) MarkVolumeReadOnly(ctx context.Context, id uint64) error {
	_, err := p.pool.Exec(ctx, `UPDATE volumes SET read_only = TRUE WHERE volume_id = $1`, int64(id))
	return err
}

func (p *Postgres) AddRepair(ctx context.Context, r Repair) error {
	if r.Op != OpPut && r.Op != OpDelete {
		return fmt.Errorf("directory: bad repair op %q", r.Op)
	}
	_, err := p.pool.Exec(ctx,
		`INSERT INTO pending_repairs (photo_id, volume_id, store, op) VALUES ($1, $2, $3, $4)
		 ON CONFLICT (photo_id, store, op) DO NOTHING`,
		int64(r.PhotoID), int64(r.VolumeID), r.Store, r.Op)
	return err
}

func (p *Postgres) PendingRepairs(ctx context.Context, limit int) ([]Repair, error) {
	rows, err := p.pool.Query(ctx,
		`SELECT id, photo_id, volume_id, store, op, created_at FROM pending_repairs ORDER BY id LIMIT $1`, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []Repair
	for rows.Next() {
		var r Repair
		var pid, vid int64
		if err := rows.Scan(&r.ID, &pid, &vid, &r.Store, &r.Op, &r.CreatedAt); err != nil {
			return nil, err
		}
		r.PhotoID, r.VolumeID = uint64(pid), uint64(vid)
		out = append(out, r)
	}
	return out, rows.Err()
}

func (p *Postgres) DeleteRepair(ctx context.Context, id int64) error {
	_, err := p.pool.Exec(ctx, `DELETE FROM pending_repairs WHERE id = $1`, id)
	return err
}
