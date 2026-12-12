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
	MaxSessions   int
	ObserverQueue int
	ArchiveDir    string
	ColdDir       string
	ColdAfter     time.Duration
	ColdSweep     time.Duration
	WriteTimeout  time.Duration
	Profiles      map[string]Profile
}

func (c Config) Validate() error {
	if err := capture.ValidateLimit(c.Limit); err != nil {
		return err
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
	if c.ColdDir != "" && c.ColdDir == c.ArchiveDir {
		return errors.New("cold storage directory must differ from the archive directory")
	}
	if c.ColdAfter < 0 {
		return errors.New("cold storage delay must be non-negative")
	}
	if c.ColdSweep < 0 {
		return errors.New("cold storage sweep interval must be non-negative")
	}
	if c.ColdAfter > 0 && c.ColdSweep <= 0 {
		return errors.New("cold storage sweep interval is required when cold_after_ms is set")
	}
	if c.ColdSweep > 0 && c.ColdSweep < 50*time.Millisecond {
		return errors.New("cold storage sweep interval must be at least 50ms")
	}
	if c.WriteTimeout < 10*time.Millisecond || c.WriteTimeout > 30*time.Second {
		return errors.New("write timeout must be between 10ms and 30s")
	}
	return validateProfiles(c.Profiles)
}

// Entry is a session addressable through the manager, either a resident Run
// or a ColdRun whose payload lives in cold storage.
type Entry interface {
	ID() string
	Tier() string
	Status() Status
}

type Manager struct {
	mu         sync.RWMutex
	config     Config
	store      *capture.Store
	cold       *capture.ColdStore
	byID       map[string]*Run
	byName     map[string]string
	coldByID   map[string]*ColdRun
	coldByName map[string]string
	closed     bool

	stopSweeper chan struct{}
	sweeperDone chan struct{}
}

type Start struct {
	Profile string
	Name    string
	Argv    []string
	Dir     string
	Env     map[string]string
	Size    capture.Size
	Mode    pty.Mode
	Limit   int
}

func NewManager(config Config) (*Manager, error) {
	if err := config.Validate(); err != nil {
		return nil, err
	}
	store, err := capture.OpenStore(config.ArchiveDir)
	if err != nil {
		return nil, err
	}
	manager := &Manager{
		config: config, store: store,
		byID: make(map[string]*Run), byName: make(map[string]string),
		coldByID: make(map[string]*ColdRun), coldByName: make(map[string]string),
	}
	if config.ColdDir != "" {
		cold, err := capture.OpenColdStore(config.ColdDir)
		if err != nil {
			return nil, err
		}
		manager.cold = cold
		if err := manager.indexCold(); err != nil {
			return nil, err
		}
	}
	config.Profiles = cloneProfiles(config.Profiles)
	manager.config = config
	if config.ColdAfter > 0 && config.ColdSweep > 0 {
		manager.stopSweeper = make(chan struct{})
		manager.sweeperDone = make(chan struct{})
		go manager.sweepLoop()
	}
	return manager, nil
}

// indexCold rebuilds the cold registry from disk without reading event
// payloads; each ColdRun loads its view lazily on first access.
func (m *Manager) indexCold() error {
	archives, err := m.cold.Index()
	if err != nil {
		return err
	}
	for _, archive := range archives {
		cold := IndexedColdRun(m.cold, archive)
		m.coldByID[archive.Header.ID] = cold
		// A label shared by more than one sealed run stays resolvable only by ID.
		name := archive.Header.Label
		if _, exists := m.coldByName[name]; exists {
			delete(m.coldByName, name)
		} else {
			m.coldByName[name] = archive.Header.ID
		}
	}
	return nil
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
	if len(m.byID)+len(m.coldByID) >= m.config.MaxSessions {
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

// Lookup resolves a name or ID against both the hot and cold registries.
// Hot runs win a label; an ambiguous cold label (shared by sealed runs) is
// resolvable only by its generated ID.
func (m *Manager) Lookup(key string) (Entry, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	if run := m.byID[key]; run != nil {
		return run, nil
	}
	if id := m.byName[key]; id != "" {
		if run := m.byID[id]; run != nil {
			return run, nil
		}
	}
	if cold := m.coldByID[key]; cold != nil {
		return cold, nil
	}
	if id := m.coldByName[key]; id != "" {
		if cold := m.coldByID[id]; cold != nil {
			return cold, nil
		}
	}
	return nil, fmt.Errorf("%w: %s", ErrNotFound, key)
}

// Get returns the resident run. A cold run is reported with ErrCold so
// mutating operations fail explicitly instead of touching sealed data.
func (m *Manager) Get(key string) (*Run, error) {
	entry, err := m.Lookup(key)
	if err != nil {
		return nil, err
	}
	run, ok := entry.(*Run)
	if !ok {
		return nil, fmt.Errorf("%w: %s", ErrCold, key)
	}
	return run, nil
}

func (m *Manager) List() []Status {
	m.mu.RLock()
	out := make([]Status, 0, len(m.byID)+len(m.coldByID))
	for _, run := range m.byID {
		out = append(out, run.Status())
	}
	for _, cold := range m.coldByID {
		out = append(out, cold.Status())
	}
	m.mu.RUnlock()
	sort.Slice(out, func(i, j int) bool {
		if out[i].Name == out[j].Name {
			return out[i].ID < out[j].ID
		}
		return out[i].Name < out[j].Name
	})
	return out
}

// Forget releases a finished hot run from the registry. A cold run is removed
// together with its cold recording, since the cold store is its only home.
func (m *Manager) Forget(key string) (Status, error) {
	m.mu.Lock()
	cold := m.coldByID[key]
	if cold == nil {
		if id := m.coldByName[key]; id != "" {
			cold = m.coldByID[id]
		}
	}
	if cold != nil {
		status := cold.Status()
		delete(m.coldByID, status.ID)
		if m.coldByName[status.Name] == status.ID {
			delete(m.coldByName, status.Name)
		}
		m.mu.Unlock()
		if err := m.cold.Remove(status.ID); err != nil && !errors.Is(err, os.ErrNotExist) {
			m.mu.Lock()
			m.coldByID[status.ID] = cold
			if _, ambiguous := m.coldByName[status.Name]; !ambiguous {
				m.coldByName[status.Name] = status.ID
			}
			m.mu.Unlock()
			return Status{}, err
		}
		return status, nil
	}
	run := m.byID[key]
	if run == nil {
		run = m.byID[m.byName[key]]
	}
	if run == nil {
		m.mu.Unlock()
		return Status{}, ErrNotFound
	}
	status := run.Status()
	if status.Phase != Finished {
		m.mu.Unlock()
		return Status{}, ErrStillRunning
	}
	delete(m.byID, status.ID)
	delete(m.byName, status.Name)
	m.mu.Unlock()
	return status, nil
}

type Recording struct {
	Header    capture.Header
	View      *capture.View
	Digest    string
	LoadError error
}

func (m *Manager) Recording(key string, archived bool) (Recording, error) {
	if archived {
		archive, err := m.store.Load(key)
		if errors.Is(err, os.ErrNotExist) {
			err = fmt.Errorf("%w: archive %s", ErrNotFound, key)
		}
		if err != nil {
			return Recording{}, err
		}
		return Recording{Header: archive.Header, View: archive.View, Digest: archive.Digest}, nil
	}
	entry, err := m.Lookup(key)
	if err != nil {
		return Recording{}, err
	}
	switch e := entry.(type) {
	case *Run:
		return e.Snapshot(), nil
	case *ColdRun:
		recording := e.Snapshot()
		if recording.LoadError != nil {
			return Recording{}, recording.LoadError
		}
		return recording, nil
	default:
		return Recording{}, ErrNotFound
	}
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

// ColdAudit validates the cold storage directory independently.
func (m *Manager) ColdAudit(ctx context.Context) (capture.Catalog, error) {
	if m.cold == nil {
		return capture.Catalog{}, errors.New("cold storage is not configured")
	}
	return m.cold.Audit(ctx)
}

// MoveToCold relocates a finished run's recording into cold storage and keeps
// the resident journal fully readable until the sealed cold copy has been
// written, reopened and verified. On any failure the hot run is untouched.
func (m *Manager) MoveToCold(key string) (Status, error) {
	if m.cold == nil {
		return Status{}, errors.New("cold storage is not configured")
	}
	m.mu.Lock()
	if existing := m.coldByID[key]; existing != nil {
		status := existing.Status()
		m.mu.Unlock()
		return status, nil
	}
	if id := m.coldByName[key]; id != "" {
		if existing := m.coldByID[id]; existing != nil {
			status := existing.Status()
			m.mu.Unlock()
			return status, nil
		}
	}
	run := m.byID[key]
	if run == nil {
		run = m.byID[m.byName[key]]
	}
	if run == nil {
		m.mu.Unlock()
		return Status{}, ErrNotFound
	}
	status := run.Status()
	if status.Phase != Finished {
		m.mu.Unlock()
		return Status{}, ErrStillRunning
	}
	snapshot := run.Snapshot()
	m.mu.Unlock()

	// All filesystem work happens outside the registry lock. Save refuses to
	// overwrite an existing cold file; a pre-existing verified file with the
	// same identity is treated as an already-completed relocation.
	archive, err := m.cold.Relocate(status.ID, snapshot.Header, snapshot.View)
	if err != nil {
		if !errors.Is(err, capture.ErrArchiveExists) {
			return Status{}, err
		}
		archive, err = m.cold.Verify(status.ID)
		if err != nil {
			return Status{}, err
		}
		if archive.Header.Bounds != status.Bounds {
			return Status{}, errors.New("cold recording conflicts with resident history")
		}
	} else if verified, verifyErr := m.cold.Verify(status.ID); verifyErr != nil {
		_ = m.cold.Remove(status.ID)
		return Status{}, verifyErr
	} else {
		archive = verified
	}

	m.mu.Lock()
	defer m.mu.Unlock()
	// Re-check under the lock: Forget or another relocation may have raced.
	current := m.byID[status.ID]
	if current == nil || current != run {
		if existing := m.coldByID[status.ID]; existing != nil {
			return existing.Status(), nil
		}
		return Status{}, ErrNotFound
	}
	cold := newColdRun(m.cold, archive, status)
	delete(m.byID, status.ID)
	delete(m.byName, status.Name)
	m.coldByID[status.ID] = cold
	// A label already used by another sealed run becomes ambiguous and stays
	// reachable only by ID; otherwise the name keeps resolving to this run.
	if mapped, exists := m.coldByName[status.Name]; exists && mapped != status.ID {
		delete(m.coldByName, status.Name)
	} else {
		m.coldByName[status.Name] = status.ID
	}
	return cold.Status(), nil
}

// sweepLoop moves finished hot runs into cold storage after the configured
// idle delay. Failures leave the resident run in place for the next pass.
func (m *Manager) sweepLoop() {
	ticker := time.NewTicker(m.config.ColdSweep)
	defer ticker.Stop()
	defer close(m.sweeperDone)
	for {
		select {
		case <-ticker.C:
			m.sweepOnce()
		case <-m.stopSweeper:
			return
		}
	}
}

func (m *Manager) sweepOnce() {
	candidates := make([]*Run, 0)
	now := time.Now()
	m.mu.RLock()
	if m.closed {
		m.mu.RUnlock()
		return
	}
	for _, run := range m.byID {
		status := run.Status()
		if status.Phase == Finished && now.Sub(status.Finished) >= m.config.ColdAfter {
			candidates = append(candidates, run)
		}
	}
	m.mu.RUnlock()
	for _, run := range candidates {
		if _, err := m.MoveToCold(run.ID()); err != nil && !errors.Is(err, ErrNotFound) {
			// The hot copy remains authoritative; the next sweep retries.
			continue
		}
	}
}

func (m *Manager) Close(ctx context.Context) error {
	m.mu.Lock()
	m.closed = true
	runs := make([]*Run, 0, len(m.byID))
	for _, run := range m.byID {
		runs = append(runs, run)
	}
	stop := m.stopSweeper
	m.mu.Unlock()

	if stop != nil {
		close(stop)
		<-m.sweeperDone
	}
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
