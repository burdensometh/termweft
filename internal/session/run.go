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
	ID         string           `json:"id"`
	Name       string           `json:"name"`
	Program    string           `json:"program"`
	PID        int              `json:"pid"`
	Phase      Phase            `json:"phase"`
	Size       capture.Size     `json:"size"`
	Opened     time.Time        `json:"opened"`
	Finished   time.Time        `json:"finished,omitempty"`
	Mode       pty.Mode         `json:"mode"`
	Bounds     capture.Bounds   `json:"bounds"`
	Pins       capture.PinUsage `json:"pins"`
	Observers  int              `json:"observers"`
	InputBytes uint64           `json:"input_bytes"`
	Fault      string           `json:"fault,omitempty"`
	Result     *capture.Result  `json:"result,omitempty"`
}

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
	mode         pty.Mode
	inputBytes   uint64
	io           IO
	fault        string
	result       *capture.Result
	history      *capture.Journal
	pins         *capture.PinBoard
	hub          *observe.Hub
	done         chan struct{}
	shutting     atomic.Bool
	writeTimeout time.Duration
}

func newRun(id string, request Start, p *pty.Process, j *capture.Journal, hub *observe.Hub, timeout time.Duration) *Run {
	pinBoard, err := capture.NewPinBoard(request.PinLimit)
	if err != nil {
		// Manager.Start normalizes and validates the budget before construction.
		panic(fmt.Sprintf("invalid pin capacity %d: %v", request.PinLimit, err))
	}
	run := &Run{
		id: id, name: request.Name, program: filepath.Base(request.Argv[0]),
		process: p, opened: time.Now().UTC(), phase: Running, initialSize: request.Size,
		size: request.Size, mode: request.Mode, history: j, pins: pinBoard, hub: hub,
		done: make(chan struct{}), writeTimeout: timeout,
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
		Phase: r.phase, Size: r.size, Opened: r.opened, Finished: r.finished, Mode: r.mode,
		Bounds: r.history.Bounds(), Pins: r.pins.Usage(), Observers: r.hub.Count(),
		InputBytes: r.inputBytes, Fault: r.fault,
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

func (r *Run) Resize(size capture.Size) (capture.Event, error) {
	if err := size.Validate(); err != nil {
		return capture.Event{}, err
	}
	r.control.Lock()
	defer r.control.Unlock()
	r.mu.Lock()
	defer r.mu.Unlock()
	if err := r.checkRunning(); err != nil {
		return capture.Event{}, err
	}
	if err := r.process.Resize(size); err != nil {
		return capture.Event{}, err
	}
	r.size = size
	return r.emitLocked(capture.Event{Kind: capture.Resize, Size: &size})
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
