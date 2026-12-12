package session

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"unicode/utf8"

	"termweft/internal/capture"
	"termweft/internal/observe"
	"termweft/internal/pty"
)

type Phase string

const (
	Running  Phase = "running"
	Finished Phase = "finished"
)

type Status struct {
	ID         string          `json:"id"`
	Name       string          `json:"name"`
	Program    string          `json:"program"`
	PID        int             `json:"pid"`
	Phase      Phase           `json:"phase"`
	Size       capture.Size    `json:"size"`
	Generation uint64          `json:"generation"`
	Opened     time.Time       `json:"opened"`
	Finished   time.Time       `json:"finished,omitempty"`
	Mode       pty.Mode        `json:"mode"`
	Bounds     capture.Bounds  `json:"bounds"`
	Observers  int             `json:"observers"`
	InputBytes uint64          `json:"input_bytes"`
	Fault      string          `json:"fault,omitempty"`
	Result     *capture.Result `json:"result,omitempty"`
}

// ResizeRequest is a conditional, idempotent dimension change.
type ResizeRequest struct {
	Size capture.Size
	// ExpectedGeneration is the generation the operator based its decision on.
	// Zero means the request does not participate in optimistic concurrency.
	ExpectedGeneration uint64
	// RequestID makes retries of the same logical adjustment idempotent. Empty
	// means every call is a distinct request.
	RequestID string
}

// ResizeOutcome reports how a resize request was resolved.
type ResizeOutcome struct {
	Accepted           bool           `json:"accepted"`
	Replayed           bool           `json:"replayed,omitempty"`
	Generation         uint64         `json:"generation"`
	ExpectedGeneration uint64         `json:"expected_generation,omitempty"`
	RequestID          string         `json:"request_id,omitempty"`
	Size               capture.Size   `json:"size"`
	Event              *capture.Event `json:"event,omitempty"`
}

// GenerationConflict carries the state that won an optimistic concurrency race.
type GenerationConflict struct {
	Expected  uint64
	Current   uint64
	Size      capture.Size
	RequestID string
}

func (e *GenerationConflict) Error() string {
	return fmt.Sprintf("window generation %d is no longer current; generation %d is applied",
		e.Expected, e.Current)
}

// maxResizeRequests bounds the memory used by idempotent resize replies.
const maxResizeRequests = 256

type Run struct {
	mu           sync.Mutex
	control      sync.Mutex
	id           string
	name         string
	program      string
	process      *pty.Process
	opened       time.Time
	finished     time.Time
	phase        Phase
	initialSize  capture.Size
	size         capture.Size
	generation   uint64
	mode         pty.Mode
	inputBytes   uint64
	io           IO
	fault        string
	result       *capture.Result
	history      *capture.Journal
	hub          *observe.Hub
	resizeCalls  map[string]ResizeOutcome
	resizeOrder  []string
	done         chan struct{}
	shutting     atomic.Bool
	writeTimeout time.Duration
}

func newRun(id string, request Start, p *pty.Process, j *capture.Journal, hub *observe.Hub, timeout time.Duration) *Run {
	run := &Run{
		id: id, name: request.Name, program: filepath.Base(request.Argv[0]),
		process: p, opened: time.Now().UTC(), phase: Running, initialSize: request.Size,
		size: request.Size, generation: 1, mode: request.Mode, history: j, hub: hub,
		resizeCalls: make(map[string]ResizeOutcome),
		done:        make(chan struct{}), writeTimeout: timeout,
	}
	if run.mode == "" {
		run.mode = pty.Cooked
	}
	run.emitLocked(capture.Event{Kind: capture.Started, Size: &run.size, At: run.opened})
	return run
}

func (r *Run) statusLocked() Status {
	status := Status{
		ID: r.id, Name: r.name, Program: r.program, PID: r.process.PID(),
		Phase: r.phase, Size: r.size, Generation: r.generation, Opened: r.opened,
		Finished: r.finished, Mode: r.mode,
		Bounds: r.history.Bounds(), Observers: r.hub.Count(), InputBytes: r.inputBytes, Fault: r.fault,
	}
	if r.result != nil {
		result := *r.result
		status.Result = &result
	}
	return status
}

func (r *Run) Status() Status {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.statusLocked()
}

func (r *Run) record() {
	waited := make(chan capture.Result, 1)
	go func() { waited <- r.process.Wait() }()
	buffer := make([]byte, 8192)
	for {
		n, err := r.process.Read(buffer)
		r.mu.Lock()
		r.noteRead(n)
		if n > 0 {
			// The journal stamps the output with the generation currently in
			// effect, so a resize boundary can never split a recorded event.
			r.emitLocked(capture.Event{Kind: capture.Output, Data: buffer[:n]})
		}
		if err != nil && !errors.Is(err, io.EOF) && !errors.Is(err, os.ErrClosed) {
			r.recordFaultLocked(err)
		}
		r.mu.Unlock()
		if err != nil {
			break
		}
	}
	result := <-waited
	r.finish(result)
}

func (r *Run) finish(result capture.Result) {
	r.control.Lock()
	defer r.control.Unlock()
	r.mu.Lock()
	defer r.mu.Unlock()
	r.process.Close()
	r.phase = Finished
	r.result = &result
	r.finished = time.Now().UTC()
	r.emitLocked(capture.Event{Kind: capture.Exit, Result: &result, At: r.finished})
	r.history.Close()
	r.hub.Close()
	close(r.done)
}

func (r *Run) emitLocked(event capture.Event) (capture.Event, error) {
	published, err := r.history.Append(event)
	if err != nil {
		r.fault = err.Error()
		return capture.Event{}, err
	}
	r.hub.Publish(published)
	return published, nil
}

func (r *Run) recordFaultLocked(err error) {
	message := strings.ToValidUTF8(err.Error(), "�")
	r.fault = message
	r.emitLocked(capture.Event{Kind: capture.Fault, Message: message})
}

func (r *Run) checkRunning() error {
	if r.phase != Running || r.shutting.Load() {
		return ErrNotRunning
	}
	return nil
}

// validResizeRequestID keeps idempotency keys to the same character set as
// archive identifiers, prefixed so callers can namespace them.
func validResizeRequestID(id string) bool {
	if len(id) == 0 || len(id) > 64 || id[0] == '-' {
		return false
	}
	for _, r := range id {
		if !(r >= 'a' && r <= 'z' || r >= '0' && r <= '9' || r == '-' || r == '_') {
			return false
		}
	}
	return true
}

// Resize applies a conditional, idempotent dimension change.
//
// The control lock serializes resize calls; the run lock then makes the
// ioctl, the size-state update and the journal append one atomic step relative
// to output recording. A repeated request ID replays the original outcome
// without touching the PTY or the journal. A stale expected generation loses
// the race and returns a GenerationConflict describing the winning state.
func (r *Run) Resize(request ResizeRequest) (ResizeOutcome, error) {
	if err := request.Size.Validate(); err != nil {
		return ResizeOutcome{}, err
	}
	if request.RequestID != "" && !validResizeRequestID(request.RequestID) {
		return ResizeOutcome{}, errors.New("resize request id must contain 1..64 lowercase ascii letters, digits, '-' or '_'")
	}
	r.control.Lock()
	defer r.control.Unlock()
	r.mu.Lock()
	defer r.mu.Unlock()
	if err := r.checkRunning(); err != nil {
		return ResizeOutcome{}, err
	}
	if request.RequestID != "" {
		if prior, ok := r.resizeCalls[request.RequestID]; ok {
			// Map lookups return a value copy, so flagging the reply does not
			// mutate the stored verdict; every retry sees the original record.
			prior.Replayed = true
			return prior, nil
		}
	}
	if request.ExpectedGeneration != 0 && request.ExpectedGeneration != r.generation {
		return ResizeOutcome{}, &GenerationConflict{
			Expected: request.ExpectedGeneration, Current: r.generation,
			Size: r.size, RequestID: request.RequestID,
		}
	}
	if request.Size == r.size {
		// Nothing changed: this is the same geometry, not a new generation.
		outcome := ResizeOutcome{
			Accepted: true, Generation: r.generation, ExpectedGeneration: request.ExpectedGeneration,
			RequestID: request.RequestID, Size: r.size,
		}
		r.rememberResize(request.RequestID, outcome)
		return outcome, nil
	}
	from := r.size
	if err := r.process.Resize(request.Size); err != nil {
		return ResizeOutcome{}, err
	}
	fromCopy := from
	published, err := r.emitLocked(capture.Event{
		Kind: capture.Resize, Size: &request.Size, FromSize: &fromCopy,
	})
	if err != nil {
		return ResizeOutcome{}, err
	}
	r.size = request.Size
	r.generation = published.Generation
	publishedCopy := published
	outcome := ResizeOutcome{
		Accepted: true, Generation: published.Generation,
		ExpectedGeneration: request.ExpectedGeneration, RequestID: request.RequestID,
		Size: request.Size, Event: &publishedCopy,
	}
	r.rememberResize(request.RequestID, outcome)
	return outcome, nil
}

func (r *Run) rememberResize(requestID string, outcome ResizeOutcome) {
	if requestID == "" {
		return
	}
	if _, exists := r.resizeCalls[requestID]; !exists {
		r.resizeOrder = append(r.resizeOrder, requestID)
		if len(r.resizeOrder) > maxResizeRequests {
			delete(r.resizeCalls, r.resizeOrder[0])
			r.resizeOrder = r.resizeOrder[1:]
		}
	}
	r.resizeCalls[requestID] = outcome
}

type InputResult struct {
	Accepted int            `json:"accepted"`
	Event    *capture.Event `json:"event,omitempty"`
	Error    string         `json:"error,omitempty"`
}

func (r *Run) Send(data []byte) (InputResult, error) {
	if len(data) == 0 || len(data) > 65536 {
		return InputResult{}, errors.New("input must contain 1..65536 bytes")
	}
	r.control.Lock()
	defer r.control.Unlock()

	r.mu.Lock()
	err := r.checkRunning()
	r.mu.Unlock()
	if err != nil {
		return InputResult{}, err
	}

	start := time.Now()
	n, writeErr := r.process.Write(data, r.writeTimeout)
	elapsed := time.Since(start)
	r.mu.Lock()
	defer r.mu.Unlock()
	r.noteWrite(len(data), n, elapsed, writeErr)
	result := InputResult{Accepted: n}
	if n != 0 {
		r.inputBytes += uint64(n)
		event, err := r.emitLocked(capture.Event{Kind: capture.Input, Count: n})
		if err != nil {
			return result, err
		}
		result.Event = &event
	}
	if writeErr != nil {
		result.Error = writeErr.Error()
	}
	return result, nil
}

func (r *Run) Mark(text string) (capture.Event, error) {
	if len(text) == 0 || len(text) > 1024 || !utf8.ValidString(text) {
		return capture.Event{}, errors.New("mark must contain 1..1024 bytes of UTF-8 text")
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if err := r.checkRunning(); err != nil {
		return capture.Event{}, err
	}
	return r.emitLocked(capture.Event{Kind: capture.Mark, Message: text})
}

func (r *Run) Signal(name string, foreground bool) (capture.Event, error) {
	r.control.Lock()
	defer r.control.Unlock()
	r.mu.Lock()
	defer r.mu.Unlock()
	if err := r.checkRunning(); err != nil {
		return capture.Event{}, err
	}
	if err := r.process.Signal(name, foreground); err != nil {
		return capture.Event{}, err
	}
	return r.emitLocked(capture.Event{Kind: capture.Signal, Message: strings.ToUpper(name)})
}

func (r *Run) Terminal() (pty.TerminalState, error) {
	r.control.Lock()
	defer r.control.Unlock()
	r.mu.Lock()
	defer r.mu.Unlock()
	if err := r.checkRunning(); err != nil {
		return pty.TerminalState{}, err
	}
	return r.process.Inspect()
}

func (r *Run) Limit(bytes int) (capture.Event, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if err := r.checkRunning(); err != nil {
		return capture.Event{}, err
	}
	if err := r.history.SetLimit(bytes); err != nil {
		return capture.Event{}, err
	}
	return r.emitLocked(capture.Event{Kind: capture.Policy, Message: fmt.Sprintf("retention=%d", bytes)})
}

func (r *Run) Snapshot() Recording {
	r.mu.Lock()
	defer r.mu.Unlock()
	return Recording{
		Header: capture.Header{ID: r.id, Label: r.name, Opened: r.opened, Size: r.initialSize},
		View:   r.history.View(),
	}
}

func (r *Run) Attach(start uint64, tail bool) (*observe.Subscription, observe.Report, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.hub.Attach(r.history.View(), start, tail)
}

func (r *Run) Wait(ctx context.Context) (Status, error) {
	select {
	case <-r.done:
		return r.Status(), nil
	case <-ctx.Done():
		return Status{}, ctx.Err()
	}
}

func (r *Run) shutdown() {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.phase == Finished || r.shutting.Swap(true) {
		return
	}
	r.process.Signal("KILL", false)
	r.process.Close()
}
