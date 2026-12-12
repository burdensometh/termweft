package session

import (
	"context"
	"errors"
	"sync"
	"time"

	"termweft/internal/capture"
	"termweft/internal/observe"
)

// ErrCold is reported when a mutating operation is attempted against a run
// whose resident recording has been released to cold storage.
var ErrCold = errors.New("session recording is in cold storage")

// ColdRun is a finished session whose event payload lives in cold storage.
// Only metadata is resident; the full View is loaded on the first read and
// cached so repeated paging stays consistent and cheap.
type ColdRun struct {
	mu       sync.Mutex
	store    *capture.ColdStore
	status   Status
	header   capture.Header
	digest   string
	view     *capture.View
	loadErr  error
	accessed time.Time
}

func newColdRun(store *capture.ColdStore, archive *capture.Archive, status Status) *ColdRun {
	status.Tier = "cold"
	status.Observers = 0
	return &ColdRun{
		store:    store,
		status:   status,
		header:   archive.Header,
		digest:   archive.Digest,
		view:     archive.View,
		accessed: time.Now().UTC(),
	}
}

// IndexedColdRun rebuilds a cold entry at service start without loading event
// payloads. The View is fetched lazily on the first read.
func IndexedColdRun(store *capture.ColdStore, archive *capture.Archive) *ColdRun {
	bounds := archive.Header.Bounds
	status := Status{
		ID:       archive.Header.ID,
		Name:     archive.Header.Label,
		Phase:    Finished,
		Tier:     "cold",
		Size:     archive.Header.Size,
		Opened:   archive.Header.Opened,
		Finished: archive.Header.Sealed,
		Mode:     "",
		Bounds:   bounds,
	}
	return &ColdRun{
		store:    store,
		status:   status,
		header:   archive.Header,
		digest:   archive.Digest,
		accessed: time.Now().UTC(),
	}
}

func (c *ColdRun) ID() string { return c.status.ID }

// Tier reports where the recording currently resides.
func (c *ColdRun) Tier() string { return "cold" }

func (c *ColdRun) Status() Status {
	c.mu.Lock()
	defer c.mu.Unlock()
	status := c.status
	status.Observers = 0
	return status
}

func (c *ColdRun) LastAccess() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.accessed
}

func (c *ColdRun) Digest() string { return c.digest }

func (c *ColdRun) Header() capture.Header { return c.header }

// loadView returns the validated cold view, loading it on first use. Loading
// is serialized so concurrent readers share one read of the cold file.
func (c *ColdRun) loadView() (*capture.View, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.view != nil {
		c.accessed = time.Now().UTC()
		return c.view, nil
	}
	if c.loadErr != nil {
		return nil, c.loadErr
	}
	archive, err := c.store.Open(c.status.ID)
	if err != nil {
		c.loadErr = err
		return nil, err
	}
	if archive.Digest != c.digest || archive.Header.Bounds != c.header.Bounds {
		c.loadErr = errors.New("cold recording changed on disk")
		return nil, c.loadErr
	}
	c.view = archive.View
	c.accessed = time.Now().UTC()
	return c.view, nil
}

func (c *ColdRun) Bounds() capture.Bounds { return c.status.Bounds }

func (c *ColdRun) Snapshot() Recording {
	view, err := c.loadView()
	if err != nil {
		return Recording{Header: c.header, Digest: c.digest, LoadError: err}
	}
	return Recording{Header: c.header, View: view, Digest: c.digest}
}

// Page serves one event page directly from the cold view.
func (c *ColdRun) Page(from uint64, limit int) (capture.Page, error) {
	view, err := c.loadView()
	if err != nil {
		return capture.Page{}, err
	}
	return view.Page(from, limit)
}

// View loads and returns the cold recording view.
func (c *ColdRun) View() (*capture.View, error) {
	return c.loadView()
}

// Attach replays a sealed recording through a cold subscription: there is no
// live stream, so frames are paged in order and the subscription ends at the
// final sequence.
func (c *ColdRun) Attach(start uint64, tail bool) (ColdSubscription, observe.Report, error) {
	view, err := c.loadView()
	if err != nil {
		return ColdSubscription{}, observe.Report{}, err
	}
	bounds := view.Bounds()
	if tail {
		start = bounds.Next
	}
	if start == 0 {
		start = bounds.First
	}
	if start < bounds.First {
		return ColdSubscription{}, observe.Report{}, &capture.PositionError{
			Requested: start, Bounds: bounds, Cause: capture.ErrBeforeFloor}
	}
	if start > bounds.Next {
		return ColdSubscription{}, observe.Report{}, &capture.PositionError{
			Requested: start, Bounds: bounds, Cause: capture.ErrAhead}
	}
	return ColdSubscription{view: view, cursor: start, bounds: bounds},
		observe.Report{Next: start, ReplayTo: bounds.Next, Bounds: bounds}, nil
}

// EventStream is the common surface of a live observe.Subscription and a
// ColdSubscription, so the local transport can serve either uniformly.
type EventStream interface {
	Next(ctx context.Context) (capture.Event, error)
	Cursor() uint64
	Bounds() capture.Bounds
	Close() error
}

// ColdSubscription pages through an immutable cold view. It mirrors the
// observe.Subscription surface used by the local transport.
type ColdSubscription struct {
	view   *capture.View
	page   []capture.Event
	cursor uint64
	bounds capture.Bounds
}

func (s *ColdSubscription) Cursor() uint64 { return s.cursor }

func (s *ColdSubscription) Bounds() capture.Bounds { return s.bounds }

// Next returns the next event or observe.ErrEnded at the sealed tail.
func (s *ColdSubscription) Next(ctx context.Context) (capture.Event, error) {
	if err := ctx.Err(); err != nil {
		return capture.Event{}, err
	}
	if s.cursor >= s.bounds.Next {
		return capture.Event{}, observe.ErrEnded
	}
	if len(s.page) == 0 {
		page, err := s.view.Page(s.cursor, 32)
		if err != nil {
			return capture.Event{}, err
		}
		if len(page.Events) == 0 {
			return capture.Event{}, errors.New("cold replay could not advance")
		}
		s.page = page.Events
	}
	event := s.page[0]
	s.page = s.page[1:]
	s.cursor++
	return event, nil
}

// Close is a no-op because a cold subscription holds no live resources.
func (s *ColdSubscription) Close() error { return nil }
