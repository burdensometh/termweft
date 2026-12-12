package capture

import (
	"bufio"
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"time"
)

const (
	archiveVersion = 1
	maxArchiveLine = 128 << 10
	maxArchiveSize = int64(MaxLimit) * 2
)

var ErrArchiveExists = errors.New("archive already exists")

type Header struct {
	Version int       `json:"version"`
	ID      string    `json:"id"`
	Label   string    `json:"label"`
	Opened  time.Time `json:"opened"`
	Sealed  time.Time `json:"sealed"`
	Size    Size      `json:"size"`
	Bounds  Bounds    `json:"bounds"`
}

type archiveFooter struct {
	Digest string `json:"sha256"`
}

type Archive struct {
	Header Header
	Digest string
	View   *View
}

type ArchiveInfo struct {
	ID      string    `json:"id"`
	Size    int64     `json:"bytes"`
	Updated time.Time `json:"updated"`
}

type Store struct {
	dir string
	mu  sync.Mutex
}

func OpenStore(path string) (*Store, error) {
	if err := os.MkdirAll(path, 0700); err != nil {
		return nil, err
	}
	info, err := os.Stat(path)
	if err != nil {
		return nil, err
	}
	if !info.IsDir() || info.Mode().Perm()&0077 != 0 {
		return nil, errors.New("archive directory must be private")
	}
	return &Store{dir: path}, nil
}

func ValidID(id string) bool {
	if len(id) == 0 || len(id) > 64 || id[0] == '.' || id[0] == '-' {
		return false
	}
	for _, r := range id {
		if !(r >= 'a' && r <= 'z' || r >= '0' && r <= '9' || r == '-' || r == '_') {
			return false
		}
	}
	return true
}

func (s *Store) path(id string) (string, error) {
	if !ValidID(id) {
		return "", errors.New("invalid archive identifier")
	}
	return filepath.Join(s.dir, id+".twrec"), nil
}

func (s *Store) Save(id string, header Header, view *View) (*Archive, error) {
	header.Sealed = time.Now().UTC()
	return s.saveSealed(id, header, view)
}

// saveSealed writes the recording without touching the header's seal time, so
// relocating an already-sealed file produces a byte-identical copy with the
// same digest.
func (s *Store) saveSealed(id string, header Header, view *View) (*Archive, error) {
	path, err := s.path(id)
	if err != nil {
		return nil, err
	}
	header.Version = archiveVersion
	header.ID = id
	header.Bounds = view.Bounds()
	if err := validateHeader(header); err != nil {
		return nil, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	temp, err := os.CreateTemp(s.dir, ".writing-*.twrec")
	if err != nil {
		return nil, err
	}
	defer os.Remove(temp.Name())
	digest, err := encode(temp, header, view)
	if err == nil {
		err = temp.Sync()
	}
	err = errors.Join(err, temp.Close())
	if err != nil {
		return nil, err
	}

	// Publish without replacing a previously sealed recording.
	if err := os.Link(temp.Name(), path); err != nil {
		if errors.Is(err, fs.ErrExist) {
			return nil, ErrArchiveExists
		}
		return nil, err
	}
	dir, err := os.Open(s.dir)
	if err != nil {
		return nil, err
	}
	if err := errors.Join(dir.Sync(), dir.Close()); err != nil {
		return nil, err
	}
	return &Archive{Header: header, View: view, Digest: digest}, nil
}

func (s *Store) Load(id string) (*Archive, error) {
	path, err := s.path(id)
	if err != nil {
		return nil, err
	}
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	st, err := f.Stat()
	if err != nil {
		return nil, err
	}
	if !st.Mode().IsRegular() || st.Size() > maxArchiveSize {
		return nil, errors.New("archive is not a supported regular file")
	}
	archive, err := decode(f)
	if err != nil {
		return nil, fmt.Errorf("archive %s: %w", id, err)
	}
	if archive.Header.ID != id {
		return nil, errors.New("archive identifier differs from filename")
	}
	return archive, nil
}

func (s *Store) List() ([]ArchiveInfo, error) {
	entries, err := os.ReadDir(s.dir)
	if err != nil {
		return nil, err
	}
	result := make([]ArchiveInfo, 0, len(entries))
	for _, entry := range entries {
		id, ok := strings.CutSuffix(entry.Name(), ".twrec")
		if !ok || !ValidID(id) || !entry.Type().IsRegular() {
			continue
		}
		info, err := entry.Info()
		if errors.Is(err, fs.ErrNotExist) {
			continue
		}
		if err != nil {
			return nil, err
		}
		result = append(result, ArchiveInfo{ID: id, Size: info.Size(), Updated: info.ModTime().UTC()})
	}
	sort.Slice(result, func(i, j int) bool { return result[i].ID < result[j].ID })
	return result, nil
}

func validateHeader(header Header) error {
	if header.Version != archiveVersion || !ValidID(header.ID) {
		return errors.New("unsupported archive header")
	}
	if header.Opened.IsZero() || header.Sealed.IsZero() || header.Sealed.Before(header.Opened) {
		return errors.New("invalid archive timestamps")
	}
	if len(header.Label) > 256 {
		return errors.New("archive label exceeds limit")
	}
	return header.Size.Validate()
}

func encode(w io.Writer, header Header, view *View) (string, error) {
	buffer := bufio.NewWriterSize(w, 65536)
	sum := sha256.New()
	enc := json.NewEncoder(io.MultiWriter(buffer, sum))
	if err := enc.Encode(header); err != nil {
		return "", err
	}
	for _, event := range view.events {
		if err := enc.Encode(event); err != nil {
			return "", err
		}
	}
	digest := hex.EncodeToString(sum.Sum(nil))
	if err := json.NewEncoder(buffer).Encode(archiveFooter{Digest: digest}); err != nil {
		return "", err
	}
	return digest, buffer.Flush()
}

func decode(r io.Reader) (*Archive, error) {
	reader := bufio.NewReaderSize(r, maxArchiveLine)
	sum := sha256.New()
	readJSON := func(target any, hash bool) error {
		line, err := reader.ReadSlice('\n')
		if err != nil {
			return err
		}
		decoder := json.NewDecoder(bytes.NewReader(line))
		decoder.DisallowUnknownFields()
		if err := decoder.Decode(target); err != nil {
			return err
		}
		var rest any
		if err := decoder.Decode(&rest); !errors.Is(err, io.EOF) {
			return errors.New("more than one object per archive line")
		}
		if hash {
			sum.Write(line)
		}
		return nil
	}
	var header Header
	if err := readJSON(&header, true); err != nil {
		return nil, err
	}
	if err := validateHeader(header); err != nil {
		return nil, err
	}
	bounds := header.Bounds
	if bounds.Next < bounds.First || bounds.Next-bounds.First > uint64(MaxLimit/112) ||
		bounds.Used < 0 || bounds.Used > MaxLimit {
		return nil, errors.New("archive claims invalid event totals")
	}
	events := make([]Event, 0, min(int(bounds.Next-bounds.First), 4096))
	used := 0
	for seq := bounds.First; seq < bounds.Next; seq++ {
		var event Event
		if err := readJSON(&event, true); err != nil {
			return nil, fmt.Errorf("event %d: %w", seq, err)
		}
		used += eventCost(event)
		if used > bounds.Used {
			return nil, errors.New("archive event data exceeds header totals")
		}
		events = append(events, event)
	}
	var footer archiveFooter
	if err := readJSON(&footer, false); err != nil {
		return nil, err
	}
	if _, err := reader.ReadByte(); !errors.Is(err, io.EOF) {
		return nil, errors.New("trailing bytes after archive footer")
	}
	digest := hex.EncodeToString(sum.Sum(nil))
	if footer.Digest != digest {
		return nil, errors.New("archive digest mismatch")
	}
	view, err := restoreView(bounds, events)
	if err != nil {
		return nil, err
	}
	return &Archive{Header: header, Digest: digest, View: view}, nil
}
