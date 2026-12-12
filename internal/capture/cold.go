package capture

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"time"
)

// ColdStore keeps sealed recordings outside the resident registry. The file
// format is the same checksummed .twrec format used by Store, so a cold
// recording can be inspected with the disconnected archive tooling.
type ColdStore struct {
	store *Store
}

// OpenColdStore opens (or creates) the private cold storage directory.
func OpenColdStore(path string) (*ColdStore, error) {
	store, err := OpenStore(path)
	if err != nil {
		return nil, err
	}
	return &ColdStore{store: store}, nil
}

func (c *ColdStore) Dir() string { return c.store.dir }

// Relocate publishes a sealed recording into cold storage and refuses to
// replace an existing cold file. A header already carrying a seal keeps it so
// the relocated bytes and digest match the source recording exactly.
func (c *ColdStore) Relocate(id string, header Header, view *View) (*Archive, error) {
	if header.Sealed.IsZero() {
		header.Sealed = time.Now().UTC()
	}
	return c.store.saveSealed(id, header, view)
}

// Verify reads the cold recording back and confirms its digest, identity and
// event continuity before the caller is allowed to drop the resident copy.
func (c *ColdStore) Verify(id string) (*Archive, error) {
	return c.store.Load(id)
}

// Open returns the validated cold recording. ColdRun uses it for lazy loading.
func (c *ColdStore) Open(id string) (*Archive, error) {
	return c.store.Load(id)
}

func (c *ColdStore) List() ([]ArchiveInfo, error) { return c.store.List() }

// Index opens every cold recording to capture its header and digest, but
// discards the event payloads. A returned ColdRun therefore carries the
// digest needed for later integrity checks without retaining the full view.
func (c *ColdStore) Index() ([]*Archive, error) {
	infos, err := c.store.List()
	if err != nil {
		return nil, err
	}
	archives := make([]*Archive, 0, len(infos))
	for _, info := range infos {
		archive, err := c.store.Load(info.ID)
		if err != nil {
			return nil, err
		}
		archive.View = nil
		archives = append(archives, archive)
	}
	return archives, nil
}

func (c *ColdStore) Audit(ctx context.Context) (Catalog, error) {
	return c.store.Audit(ctx)
}

// Remove deletes a cold recording. It returns os.ErrNotExist when absent.
func (c *ColdStore) Remove(id string) error {
	path, err := c.store.path(id)
	if err != nil {
		return err
	}
	if err := os.Remove(path); err != nil {
		return err
	}
	dir, err := os.Open(c.store.dir)
	if err != nil {
		return err
	}
	return errors.Join(dir.Sync(), dir.Close())
}

// MoveToCold copies a recording from the hot store into the cold store and
// verifies the destination by reopening it. The hot copy is untouched so the
// resident journal remains the source of truth until the manager releases it.
func (s *Store) MoveToCold(ctx context.Context, id string, cold *ColdStore) (*Archive, error) {
	if cold == nil {
		return nil, errors.New("cold storage is not configured")
	}
	if filepath.Clean(s.dir) == filepath.Clean(cold.store.dir) {
		return nil, errors.New("cold storage must be a different directory")
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	archive, err := s.Load(id)
	if err != nil {
		return nil, err
	}
	relocated, err := cold.Relocate(id, archive.Header, archive.View)
	if err != nil {
		return nil, err
	}
	// The cold copy must be provably readable before any resident data is freed.
	reopened, err := cold.Verify(id)
	if err != nil {
		_ = cold.Remove(id)
		return nil, err
	}
	if reopened.Digest != relocated.Digest || reopened.Header.Bounds != archive.Header.Bounds {
		_ = cold.Remove(id)
		return nil, errors.New("cold recording failed verification")
	}
	return reopened, nil
}
