package capture

import (
	"context"
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"time"
)

type Finding struct {
	Name          string    `json:"name"`
	ID            string    `json:"id,omitempty"`
	PhysicalBytes int64     `json:"physical_bytes"`
	Updated       time.Time `json:"updated"`
	State         string    `json:"state"`
	Reason        string    `json:"reason,omitempty"`
	Digest        string    `json:"sha256,omitempty"`
	Bounds        *Bounds   `json:"bounds,omitempty"`
}

type Catalog struct {
	Entries       []Finding `json:"entries"`
	Valid         int       `json:"valid"`
	Invalid       int       `json:"invalid"`
	Staging       int       `json:"staging"`
	Other         int       `json:"other"`
	DiskBytes     int64     `json:"disk_bytes"`
	RecordedBytes uint64    `json:"recorded_bytes"`
}

func classify(name string) (string, string) {
	id, ok := strings.CutSuffix(name, ".twrec")
	if !ok {
		return "", "other"
	}
	if strings.HasPrefix(id, ".writing-") {
		return "", "staging"
	}
	if ValidID(id) {
		return id, "archive"
	}
	return "", "other"
}

// Audit validates each recording with the disconnected reader. A failed
// recording does not prevent inspection of the other contents.
func (s *Store) Audit(ctx context.Context) (Catalog, error) {
	report := Catalog{Entries: []Finding{}}
	entries, err := os.ReadDir(s.dir)
	if err != nil {
		return report, err
	}
	for _, entry := range entries {
		if err := ctx.Err(); err != nil {
			return report, err
		}
		row, skip := s.inspect(entry)
		if skip {
			continue
		}
		report.DiskBytes += row.PhysicalBytes
		switch row.State {
		case "valid":
			report.Valid++
			report.RecordedBytes += uint64(row.Bounds.RetainedBytes)
		case "invalid":
			report.Invalid++
		case "staging":
			report.Staging++
		default:
			report.Other++
		}
		report.Entries = append(report.Entries, row)
	}
	sort.Slice(report.Entries, func(i, j int) bool { return report.Entries[i].Name < report.Entries[j].Name })
	return report, nil
}

func (s *Store) inspect(entry fs.DirEntry) (Finding, bool) {
	id, kind := classify(entry.Name())
	finding := Finding{ID: id, Name: entry.Name(), State: kind}
	info, err := entry.Info()
	if errors.Is(err, fs.ErrNotExist) {
		return finding, true
	}
	if err != nil {
		finding.State, finding.Reason = "invalid", err.Error()
		return finding, false
	}
	finding.Updated = info.ModTime().UTC()
	if info.Mode().IsRegular() {
		finding.PhysicalBytes = info.Size()
	} else if kind != "other" {
		finding.State, finding.Reason = "invalid", "expected a regular recording file"
		return finding, false
	}
	if kind != "archive" {
		return finding, false
	}
	archive, err := s.Load(id)
	if errors.Is(err, fs.ErrNotExist) {
		return finding, true
	}
	if err != nil {
		finding.State, finding.Reason = "invalid", err.Error()
		return finding, false
	}
	finding.State, finding.Digest, finding.Bounds = "valid", archive.Digest, &archive.Header.Bounds
	return finding, false
}

func (s *Store) Clone(ctx context.Context, id string, destination *Store, copyID string) (*Archive, error) {
	if destination == nil {
		return nil, errors.New("missing recording destination")
	}
	if copyID == "" {
		copyID = id
	}
	if s.dir == destination.dir && copyID == id {
		return nil, ErrArchiveExists
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	source, err := s.Load(id)
	if err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	copy, err := destination.Save(copyID, source.Header, source.View)
	if err != nil {
		return nil, err
	}
	reopened, err := destination.Load(copyID)
	if err != nil {
		return nil, err
	}
	if reopened.Digest != copy.Digest || reopened.Header.Bounds != source.Header.Bounds {
		return nil, errors.New("copied recording differs from original")
	}
	return reopened, nil
}

func (s *Store) findStaging(name string) (fs.FileInfo, error) {
	if filepath.Base(name) != name {
		return nil, errors.New("invalid staging filename")
	}
	if _, kind := classify(name); kind != "staging" {
		return nil, errors.New("file is not a recognized staging name")
	}
	info, err := os.Lstat(filepath.Join(s.dir, name))
	if err != nil {
		return nil, err
	}
	if !info.Mode().IsRegular() {
		return nil, errors.New("file is not a regular recording")
	}
	return info, nil
}

// Staging reports an uncommitted file's last observed size. It does not
// interpret incomplete recordings or publish them under a final name.
func (s *Store) Staging(name string) (Finding, error) {
	info, err := s.findStaging(name)
	if err != nil {
		return Finding{}, err
	}
	return Finding{Name: name, PhysicalBytes: info.Size(),
		Updated: info.ModTime().UTC(), State: "staging"}, nil
}
