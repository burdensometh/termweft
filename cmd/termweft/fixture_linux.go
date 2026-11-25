package main

import (
	"bufio"
	"context"
	"encoding/base64"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"os/exec"
	"os/signal"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"
	"unicode/utf8"

	"termweft/internal/pty"
)

func fixture(ctx context.Context, args []string) error {
	if len(args) == 0 {
		return errors.New("fixture requires board, drain, pulse, or storyboard")
	}
	switch args[0] {
	case "board":
		return board(ctx, args[1:])
	case "drain":
		return drainFixture(args[1:])
	case "drain-tail":
		return drainTail(args[1:])
	case "pulse":
		return pulse(ctx, args[1:])
	case "storyboard":
		return storyboard(ctx, args[1:])
	default:
		return fmt.Errorf("unknown fixture %q", args[0])
	}
}

type fixtureWriter struct {
	mu  sync.Mutex
	out io.Writer
}

func (w *fixtureWriter) write(data []byte) error {
	w.mu.Lock()
	defer w.mu.Unlock()
	n, err := w.out.Write(data)
	if err == nil && n != len(data) {
		err = io.ErrShortWrite
	}
	return err
}

func (w *fixtureWriter) line(format string, args ...any) error {
	return w.write(append(fmt.Appendf(nil, format, args...), '\n'))
}

const (
	maxBurstRows  = 100000
	maxBurstWidth = 256
)

func board(ctx context.Context, args []string) error {
	flags := flag.NewFlagSet("fixture board", flag.ContinueOnError)
	label := flags.String("label", "board", "annotation emitted by the application")
	if err := flags.Parse(args); err != nil {
		return err
	}
	if flags.NArg() > 0 || !validLabel(*label) {
		return errors.New("invalid fixture label or unexpected argument")
	}
	w := &fixtureWriter{out: os.Stdout}
	winch := make(chan os.Signal, 8)
	signal.Notify(winch, syscall.SIGWINCH)
	defer signal.Stop(winch)

	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	go watchDimensions(ctx, w, winch)
	if err := printDimensions(w, "READY "+*label); err != nil {
		return err
	}
	reader := bufio.NewScanner(os.Stdin)
	reader.Buffer(make([]byte, 4096), 65536)
	for reader.Scan() {
		done, err := boardCommand(ctx, w, *label, strings.TrimSuffix(reader.Text(), "\r"))
		if err != nil {
			if err := w.line("ERROR %s", err); err != nil {
				return err
			}
		}
		if done || ctx.Err() != nil {
			return ctx.Err()
		}
	}
	return reader.Err()
}

func validLabel(value string) bool {
	return len(value) > 0 && len(value) <= 32 && strings.IndexFunc(value, func(r rune) bool {
		return r != '_' && r != '-' && (r < '0' || r > '9') &&
			(r < 'a' || r > 'z') && (r < 'A' || r > 'Z')
	}) == -1
}

func watchDimensions(ctx context.Context, writer *fixtureWriter, signals <-chan os.Signal) {
	for {
		select {
		case <-signals:
			if err := printDimensions(writer, "WINCH"); err != nil {
				return
			}
		case <-ctx.Done():
			return
		}
	}
}

func printDimensions(writer *fixtureWriter, tag string) error {
	size, err := pty.GetSize(os.Stdout)
	if err != nil {
		return err
	}
	return writer.line("%s %dx%d", tag, size.Rows, size.Cols)
}

func boardCommand(ctx context.Context, w *fixtureWriter, label, input string) (bool, error) {
	name, rest, _ := strings.Cut(input, " ")
	switch name {
	case "":
		return false, nil
	case "quit":
		return true, w.line("BYE %s", label)
	case "window":
		return false, printDimensions(w, "SIZE "+rest)
	case "say":
		return false, w.line("%s SAID %s", label, rest)
	case "write":
		data, err := base64.StdEncoding.DecodeString(rest)
		if err != nil || len(data) > 24576 {
			return false, errors.New("write expects at most 24576 decoded bytes")
		}
		return false, w.write(data)
	case "split":
		return false, splitStory(ctx, w)
	case "burst":
		return false, boardBurst(ctx, w, label, rest)
	case "screen":
		return false, screenStep(w, rest)
	case "pause":
		ms, err := readInt(rest, 1, 5000)
		if err != nil {
			return false, err
		}
		return false, sleep(ctx, time.Duration(ms)*time.Millisecond)
	case "attrs":
		state, err := pty.GetAttributes(os.Stdout)
		if err != nil {
			return false, err
		}
		return false, w.line("ATTR echo=%t canonical=%t signals=%t output=%t",
			state.Echo, state.Canonical, state.Signals, state.PostProcess)
	default:
		return false, errors.New("unknown board command")
	}
}

func splitStory(ctx context.Context, w *fixtureWriter) error {
	pieces := [][]byte{
		[]byte("BEGIN \xe7"),
		[]byte("\x95"),
		[]byte("\x8c \x1b[3"),
		[]byte("1mAL"),
		[]byte("\x1b[0mPHA\nEND\n"),
	}
	for _, data := range pieces {
		if err := w.write(data); err != nil {
			return err
		}
		if err := sleep(ctx, 35*time.Millisecond); err != nil {
			return err
		}
	}
	return nil
}

func readInt(text string, low, high int) (int, error) {
	value, err := strconv.Atoi(text)
	if err != nil || value < low || value > high {
		return 0, fmt.Errorf("integer must be between %d and %d", low, high)
	}
	return value, nil
}

func boardBurst(ctx context.Context, w *fixtureWriter, label, args string) error {
	parts := strings.Fields(args)
	if len(parts) != 2 {
		return errors.New("burst expects row count and width")
	}
	count, err := readInt(parts[0], 1, maxBurstRows)
	if err != nil {
		return err
	}
	width, err := readInt(parts[1], 1, maxBurstWidth)
	if err != nil {
		return err
	}
	payload := strings.Repeat("q", width)
	var batch []byte
	for row := 0; row < count; row++ {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		batch = fmt.Appendf(batch, "%s %06d %s\n", label, row, payload)
		if len(batch) >= 4096 || row+1 == count {
			if err := w.write(batch); err != nil {
				return err
			}
			batch = batch[:0]
		}
	}
	return w.line("BURST-END %s %d", label, count)
}

func screenStep(w *fixtureWriter, phase string) error {
	switch phase {
	case "main":
		return w.write([]byte("\x1b[2J\x1b[HMAIN\x1b[3;5Hgreen apple\x1b[5;2Hbefore"))
	case "alt":
		return w.write([]byte("\x1b[?1049h\x1b[2J\x1b[HALT\x1b[2;3Hsilver pear\x1b[4;4Hswitch"))
	case "edit":
		return w.write([]byte("\x1b[2;3H\x1b[0Kred plum\x1b[6;2Hchanged"))
	case "return":
		return w.write([]byte("\x1b[?1049l\x1b[6;2Hreturned"))
	default:
		return errors.New("screen expects main, alt, edit, or return")
	}
}

func sleep(ctx context.Context, duration time.Duration) error {
	timer := time.NewTimer(duration)
	defer timer.Stop()
	select {
	case <-timer.C:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func drainFixture(args []string) error {
	flags := flag.NewFlagSet("fixture drain", flag.ContinueOnError)
	delay := flags.Int("delay", 1000, "delay before inherited slave writes")
	code := flags.Int("code", 7, "terminal leader's exit status")
	if err := flags.Parse(args); err != nil {
		return err
	}
	if *delay < 10 || *delay > 15000 || *code < 0 || *code > 125 || flags.NArg() != 0 {
		return errors.New("drain requires delay 10..15000ms and exit code 0..125")
	}
	self, err := os.Executable()
	if err != nil {
		return err
	}
	readiness, childReady, err := os.Pipe()
	if err != nil {
		return err
	}
	defer readiness.Close()
	cmd := exec.Command(self, "fixture", "drain-tail", strconv.Itoa(*delay))
	cmd.Stdin, cmd.Stdout, cmd.Stderr = os.Stdin, os.Stdout, os.Stderr
	cmd.ExtraFiles = []*os.File{childReady}
	if err := cmd.Start(); err != nil {
		childReady.Close()
		return err
	}
	childReady.Close()
	var response [1]byte
	if _, err := io.ReadFull(readiness, response[:]); err != nil {
		return err
	}
	if response[0] != 'Y' {
		return errors.New("tail writer failed its readiness check")
	}
	fmt.Fprintf(os.Stdout, "LEADER PID=%d CHILD=%d CODE=%d\n", os.Getpid(), cmd.Process.Pid, *code)
	os.Exit(*code)
	return nil
}

func drainTail(args []string) error {
	if len(args) != 1 {
		return errors.New("drain writer requires delay")
	}
	delay, err := readInt(args[0], 10, 15000)
	if err != nil {
		return err
	}
	ready := os.NewFile(3, "tail-ready")
	if ready == nil {
		return errors.New("drain writer requires inherited readiness pipe")
	}
	signal.Ignore(syscall.SIGHUP)
	_, err = ready.Write([]byte{'Y'})
	if closeErr := ready.Close(); err != nil || closeErr != nil {
		return errors.Join(err, closeErr)
	}
	time.Sleep(time.Duration(delay) * time.Millisecond)
	_, err = fmt.Fprintf(os.Stdout, "TAIL PID=%d retained\n", os.Getpid())
	return err
}

func pulse(ctx context.Context, args []string) error {
	flags := flag.NewFlagSet("fixture pulse", flag.ContinueOnError)
	label := flags.String("label", "pulse", "label printed with each update")
	step := flags.Int("step", 40, "interval in milliseconds")
	count := flags.Int("count", 40, "number of output updates")
	if err := flags.Parse(args); err != nil {
		return err
	}
	if flags.NArg() != 0 || *step < 5 || *step > 2000 || *count < 1 || *count > 10000 || !validLabel(*label) {
		return errors.New("invalid pulse fixture settings")
	}
	w := &fixtureWriter{out: os.Stdout}
	if err := printDimensions(w, "READY "+*label); err != nil {
		return err
	}
	for i := 0; i < *count; i++ {
		if err := sleep(ctx, time.Duration(*step)*time.Millisecond); err != nil {
			return err
		}
		if err := w.line("%s PULSE %06d", *label, i); err != nil {
			return err
		}
	}
	return w.line("%s COMPLETE %d", *label, *count)
}

func storyboard(ctx context.Context, args []string) error {
	flags := flag.NewFlagSet("fixture storyboard", flag.ContinueOnError)
	step := flags.Int("step", 100, "interval in milliseconds")
	title := flags.String("title", "Archive rehearsal", "terminal title")
	if err := flags.Parse(args); err != nil {
		return err
	}
	if flags.NArg() != 0 || *step < 5 || *step > 2000 || len(*title) > 40 ||
		!utf8.ValidString(*title) || strings.ContainsAny(*title, "\x1b\x07\n\r") {
		return errors.New("invalid storyboard settings")
	}
	w := &fixtureWriter{out: os.Stdout}
	if err := w.write([]byte("\x1b]2;" + *title + "\x07")); err != nil {
		return err
	}
	for _, name := range []string{"main", "alt", "edit", "return"} {
		if err := screenStep(w, name); err != nil {
			return err
		}
		if err := sleep(ctx, time.Duration(*step)*time.Millisecond); err != nil {
			return err
		}
	}
	return nil
}
