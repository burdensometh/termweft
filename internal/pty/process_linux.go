package pty

import (
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"termweft/internal/capture"
)

type Spec struct {
	Argv []string
	Dir  string
	Env  map[string]string
	Size capture.Size
	Mode Mode
}

type Process struct {
	master   *os.File
	cmd      *exec.Cmd
	started  time.Time
	waitOnce sync.Once
	result   capture.Result
	writeMu  sync.Mutex
}

func Start(spec Spec) (*Process, error) {
	if len(spec.Argv) == 0 || len(spec.Argv) > 128 || spec.Argv[0] == "" {
		return nil, errors.New("a command and at most 127 arguments are required")
	}
	if err := spec.Size.Validate(); err != nil {
		return nil, err
	}
	if spec.Mode == "" {
		spec.Mode = Cooked
	}
	if _, err := ParseMode(string(spec.Mode)); err != nil {
		return nil, err
	}
	env, err := environment(spec.Env)
	if err != nil {
		return nil, err
	}
	master, slave, err := openPair(spec.Size, spec.Mode)
	if err != nil {
		return nil, err
	}
	defer slave.Close()
	cmd := exec.Command(spec.Argv[0], spec.Argv[1:]...)
	cmd.Dir = spec.Dir
	cmd.Env = env
	cmd.Stdin = slave
	cmd.Stdout = slave
	cmd.Stderr = slave
	cmd.SysProcAttr = &syscall.SysProcAttr{Setsid: true, Setctty: true, Ctty: 0}
	started := time.Now()
	if err := cmd.Start(); err != nil {
		master.Close()
		return nil, fmt.Errorf("start terminal program: %w", err)
	}
	return &Process{master: master, cmd: cmd, started: started}, nil
}

func environment(extra map[string]string) ([]string, error) {
	if len(extra) > 64 {
		return nil, errors.New("at most 64 environment overrides are accepted")
	}
	values := map[string]string{"TERM": "xterm-256color"}
	for key, value := range extra {
		if !validEnvKey(key) || strings.ContainsRune(value, 0) || len(value) > 4096 {
			return nil, fmt.Errorf("invalid environment override %q", key)
		}
		values[key] = value
	}
	env := make([]string, 0, 48+len(values))
	for _, entry := range os.Environ() {
		key, _, ok := strings.Cut(entry, "=")
		if ok {
			if _, overridden := values[key]; !overridden {
				env = append(env, entry)
			}
		}
	}
	for key, value := range values {
		env = append(env, key+"="+value)
	}
	return env, nil
}

func validEnvKey(key string) bool {
	if len(key) == 0 || len(key) > 128 {
		return false
	}
	for i, c := range key {
		letter := c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' || c == '_'
		digit := c >= '0' && c <= '9'
		if !letter && (i == 0 || !digit) {
			return false
		}
	}
	return true
}

func (p *Process) PID() int { return p.cmd.Process.Pid }

func (p *Process) Read(data []byte) (int, error) {
	n, err := p.master.Read(data)
	if errors.Is(err, syscall.EIO) {
		return n, io.EOF
	}
	return n, err
}

func (p *Process) Write(data []byte, timeout time.Duration) (int, error) {
	p.writeMu.Lock()
	defer p.writeMu.Unlock()
	if err := p.master.SetWriteDeadline(time.Now().Add(timeout)); err != nil {
		return 0, err
	}
	defer p.master.SetWriteDeadline(time.Time{})
	n, err := p.master.Write(data)
	if err == nil && n != len(data) {
		err = io.ErrShortWrite
	}
	return n, err
}

func (p *Process) Wait() capture.Result {
	p.waitOnce.Do(func() {
		err := p.cmd.Wait()
		completed := time.Now()
		p.result = capture.Result{
			Code:        -1,
			Elapsed:     completed.Sub(p.started),
			CompletedAt: completed.UTC(),
		}
		if state := p.cmd.ProcessState; state != nil {
			p.result.Code = state.ExitCode()
			if status, ok := state.Sys().(syscall.WaitStatus); ok && status.Signaled() {
				p.result.Signal = signalName(status.Signal())
				p.result.Code = 128 + int(status.Signal())
			}
		}
		var exitErr *exec.ExitError
		if err != nil && !errors.As(err, &exitErr) {
			p.result.Error = err.Error()
		}
	})
	return p.result
}

func (p *Process) Close() error { return p.master.Close() }

func (p *Process) Resize(size capture.Size) error { return SetSize(p.master, size) }

type TerminalState struct {
	Size       capture.Size `json:"size"`
	Attributes Attributes   `json:"attributes"`
	Foreground int          `json:"foreground,omitempty"`
}

func (p *Process) Inspect() (TerminalState, error) {
	size, err := GetSize(p.master)
	if err != nil {
		return TerminalState{}, err
	}
	attrs, err := GetAttributes(p.master)
	if err != nil {
		return TerminalState{}, err
	}
	group, _ := foregroundGroup(p.master)
	return TerminalState{Size: size, Attributes: attrs, Foreground: group}, nil
}

func (p *Process) Signal(name string, foreground bool) error {
	signal, err := parseSignal(name)
	if err != nil {
		return err
	}
	group := p.PID()
	if foreground {
		group, err = foregroundGroup(p.master)
		if err != nil {
			return fmt.Errorf("read foreground group: %w", err)
		}
	}
	if err := syscall.Kill(-group, signal); err != nil {
		return fmt.Errorf("signal terminal process group: %w", err)
	}
	return nil
}

func parseSignal(name string) (syscall.Signal, error) {
	switch strings.ToUpper(strings.TrimPrefix(strings.ToUpper(name), "SIG")) {
	case "HUP":
		return syscall.SIGHUP, nil
	case "INT":
		return syscall.SIGINT, nil
	case "TERM":
		return syscall.SIGTERM, nil
	case "KILL":
		return syscall.SIGKILL, nil
	case "STOP":
		return syscall.SIGSTOP, nil
	case "CONT":
		return syscall.SIGCONT, nil
	default:
		return 0, fmt.Errorf("unsupported terminal signal %q", name)
	}
}

func signalName(signal syscall.Signal) string {
	switch signal {
	case syscall.SIGHUP:
		return "HUP"
	case syscall.SIGINT:
		return "INT"
	case syscall.SIGTERM:
		return "TERM"
	case syscall.SIGKILL:
		return "KILL"
	case syscall.SIGSTOP:
		return "STOP"
	case syscall.SIGCONT:
		return "CONT"
	default:
		return strconv.Itoa(int(signal))
	}
}
