package session

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"sort"
	"strings"
	"sync"
	"time"
	"unicode"
	"unicode/utf8"

	"termweft/internal/capture"
	"termweft/internal/observe"
	"termweft/internal/pty"
)

var (
	ErrNotFound       = errors.New("session not found")
	ErrNameUsed       = errors.New("session name is in use")
	ErrCapacity       = errors.New("session capacity reached")
	ErrServiceClosing = errors.New("session manager is closing")
	ErrNotRunning     = errors.New("session is no longer running")
	ErrStillRunning   = errors.New("session is still running")
)

type Config struct {
	Limit         int
	PinLimit      int
	MaxSessions   int
	ObserverQueue int
	ArchiveDir    string
	WriteTimeout  time.Duration
	Profiles      map[string]Profile
}

func (c Config) Validate() error {
	if err := capture.ValidateLimit(c.Limit); err != nil {
		return err
	}
	if c.PinLimit != 0 {
		if err := capture.ValidatePinLimit(c.PinLimit); err != nil {
			return err
		}
	}
	if c.MaxSessions <= 0 || c.MaxSessions > 256 {
		return errors.New("maximum session count must be between 1 and 256")
	}
	if c.ObserverQueue <= 0 || c.ObserverQueue > observe.MaxQueue {
		return errors.New("observer queue size must be between 1 and 256")
	}
	if c.ArchiveDir == "" {
		return errors.New("archive directory is required")
	}
	if c.WriteTimeout < 10*time.Millisecond || c.WriteTimeout > 30*time.Second {
		return errors.New("write timeout must be between 10ms and 30s")
	}
	return validateProfiles(c.Profiles)
}

type Manager struct {
	mu     sync.RWMutex
	config Config
	store  *capture.Store
	byID   map[string]*Run
	byName map[string]string
	closed bool
}

type Start struct {
	Profile  string
	Name     string
	Argv     []string
	Dir      string
	Env      map[string]string
	Size     capture.Size
	Mode     pty.Mode
	Limit    int
	PinLimit int
}

func NewManager(config Config) (*Manager, error) {
	if err := config.Validate(); err != nil {
		return nil, err
	}
	store, err := capture.OpenStore(config.ArchiveDir)
	if err != nil {
		return nil, err
	}
	config.Profiles = cloneProfiles(config.Profiles)
	return &Manager{
		config: config, store: store,
		byID: make(map[string]*Run), byName: make(map[string]string),
	}, nil
}

func makeID() (string, error) {
	var raw [10]byte
	if _, err := rand.Read(raw[:]); err != nil {
		return "", err
	}
	return "tw-" + hex.EncodeToString(raw[:]), nil
}

func ValidateName(name string) error {
	if len(name) == 0 || len(name) > 128 || !utf8.ValidString(name) || strings.TrimSpace(name) != name {
		return errors.New("session name must contain 1..128 bytes and have no surrounding space")
	}
	if strings.HasPrefix(name, "tw-") {
		return errors.New("session names beginning with tw- are reserved for identifiers")
	}
	for _, r := range name {
		if unicode.IsControl(r) {
			return errors.New("session name contains a control character")
		}
	}
	return nil
}

func (m *Manager) Start(request Start) (*Run, error) {
	if err := ValidateName(request.Name); err != nil {
		return nil, err
	}
	request, err := m.prepare(request)
	if err != nil {
		return nil, err
	}
	if request.PinLimit == 0 {
		request.PinLimit = m.config.PinLimit
	}
	if request.PinLimit == 0 {
		// The session retention budget is the capacity shared by retained
		// marker ranges unless an explicit pin budget was configured.
		request.PinLimit = request.Limit
	}
	if _, err := capture.NormalizePinLimit(request.PinLimit); err != nil {
		return nil, err
	}
	history, err := capture.NewJournal(request.Limit)
	if err != nil {
		return nil, err
	}
	hub, err := observe.NewHub(m.config.ObserverQueue)
	if err != nil {
		return nil, err
	}
	id, err := makeID()
	if err != nil {
		return nil, err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.closed {
		return nil, ErrServiceClosing
	}
	if _, taken := m.byName[request.Name]; taken {
		return nil, ErrNameUsed
	}
	if len(m.byID) >= m.config.MaxSessions {
		return nil, ErrCapacity
	}
	p, err := pty.Start(pty.Spec{
		Argv: request.Argv, Dir: request.Dir, Env: request.Env,
		Size: request.Size, Mode: request.Mode,
	})
	if err != nil {
		return nil, err
	}
	run := newRun(id, request, p, history, hub, m.config.WriteTimeout)
	m.byID[id] = run
	m.byName[request.Name] = id
	go run.record()
	return run, nil
}

func (m *Manager) Get(key string) (*Run, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	if run := m.byID[key]; run != nil {
		return run, nil
	}
	if run := m.byID[m.byName[key]]; run != nil {
		return run, nil
	}
	return nil, fmt.Errorf("%w: %s", ErrNotFound, key)
}

func (m *Manager) List() []Status {
	m.mu.RLock()
	runs := make([]*Run, 0, len(m.byID))
	for _, run := range m.byID {
		runs = append(runs, run)
	}
	m.mu.RUnlock()
	out := make([]Status, 0, len(runs))
	for _, run := range runs {
		out = append(out, run.Status())
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].Name == out[j].Name {
			return out[i].ID < out[j].ID
		}
		return out[i].Name < out[j].Name
	})
	return out
}

func (m *Manager) Forget(key string) (Status, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	run := m.byID[key]
	if run == nil {
		run = m.byID[m.byName[key]]
	}
	if run == nil {
		return Status{}, ErrNotFound
	}
	status := run.Status()
	if status.Phase != Finished {
		return Status{}, ErrStillRunning
	}
	delete(m.byID, status.ID)
	delete(m.byName, status.Name)
	return status, nil
}

type Recording struct {
	Header capture.Header
	View   *capture.View
	// Reader is the pin-aware merged reader for a live session. It is nil for
	// sealed archives, which contain only the exported contiguous snapshot.
	Reader capture.Reader
	Digest string
}

func (m *Manager) Recording(key string, archived bool) (Recording, error) {
	if !archived {
		run, err := m.Get(key)
		if err != nil {
			return Recording{}, err
		}
		return run.SnapshotRecording(), nil
	}
	archive, err := m.store.Load(key)
	if errors.Is(err, os.ErrNotExist) {
		err = fmt.Errorf("%w: archive %s", ErrNotFound, key)
	}
	if err != nil {
		return Recording{}, err
	}
	return Recording{Header: archive.Header, View: archive.View, Digest: archive.Digest}, nil
}

func (m *Manager) Export(key, id string) (*capture.Archive, error) {
	run, err := m.Get(key)
	if err != nil {
		return nil, err
	}
	if id == "" {
		id = run.id
	}
	snapshot := run.Snapshot()
	return m.store.Save(id, snapshot.Header, snapshot.View)
}

func (m *Manager) Archives() ([]capture.ArchiveInfo, error) {
	return m.store.List()
}

func (m *Manager) Audit(ctx context.Context) (capture.Catalog, error) {
	return m.store.Audit(ctx)
}

func (m *Manager) Close(ctx context.Context) error {
	m.mu.Lock()
	m.closed = true
	runs := make([]*Run, 0, len(m.byID))
	for _, run := range m.byID {
		runs = append(runs, run)
	}
	m.mu.Unlock()

	for _, run := range runs {
		run.shutdown()
	}
	for _, run := range runs {
		if _, err := run.Wait(ctx); err != nil {
			return err
		}
	}
	return nil
}
