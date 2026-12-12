package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"strings"
	"time"

	"termweft/internal/local"
)

func control(ctx context.Context, args []string) error {
	flags := flag.NewFlagSet("ctl", flag.ContinueOnError)
	socket := flags.String("socket", socketDefault(), "absolute socket path")
	timeout := flags.Duration("deadline", 15*time.Second, "maximum request duration")
	if err := flags.Parse(args); err != nil {
		return err
	}
	args = flags.Args()
	if len(args) == 0 {
		return errors.New("ctl requires an operation")
	}
	request, err := parseOperation(args[0], args[1:])
	if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(ctx, *timeout)
	defer cancel()
	return sendAndWrite(ctx, local.Client{Path: *socket}, request, os.Stdout)
}

func rpc(ctx context.Context, args []string) error {
	flags := flag.NewFlagSet("rpc", flag.ContinueOnError)
	socket := flags.String("socket", socketDefault(), "absolute socket path")
	timeout := flags.Duration("deadline", time.Minute, "maximum duration including a watch")
	if err := flags.Parse(args); err != nil {
		return err
	}
	if flags.NArg() != 0 {
		return errors.New("rpc reads one JSON request from stdin")
	}
	decoder := json.NewDecoder(io.LimitReader(os.Stdin, local.MaxRequest))
	decoder.DisallowUnknownFields()
	var request local.Request
	if err := decoder.Decode(&request); err != nil {
		return err
	}
	var extra any
	if err := decoder.Decode(&extra); !errors.Is(err, io.EOF) {
		return errors.New("rpc accepts exactly one request")
	}
	ctx, cancel := context.WithTimeout(ctx, *timeout)
	defer cancel()
	return sendAndWrite(ctx, local.Client{Path: *socket}, request, os.Stdout)
}

func sendAndWrite(ctx context.Context, client local.Client, request local.Request, output io.Writer) error {
	wire, err := client.Open(ctx, request)
	if err != nil {
		return err
	}
	defer wire.Close()
	enc := json.NewEncoder(output)
	for {
		message, err := wire.Next()
		if err != nil {
			return err
		}
		if err := enc.Encode(message); err != nil {
			return err
		}
		if message.Error != nil {
			return message.Error
		}
		if message.Kind == "result" || message.Kind == "end" {
			return nil
		}
	}
}

func parseOperation(op string, args []string) (local.Request, error) {
	req := local.Request{Op: op}
	switch op {
	case "ping", "list", "archives", "audit", "overview", "profiles":
		if len(args) != 0 {
			return req, fmt.Errorf("%s takes no positional arguments", op)
		}
	case "start":
		return parseStart(req, args)
	case "bytes", "search", "events", "watch", "screen", "timeline", "seek", "play", "compare", "account", "output":
		return parseRead(req, args)
	case "watch-many":
		return parseGroup(req, args)
	case "status", "forget", "term", "archive-info", "metrics":
		if len(args) != 1 {
			return req, fmt.Errorf("%s requires a session or recording identifier", op)
		}
		req.ID = args[0]
	case "send", "resize", "mark", "signal", "retain", "wait", "export":
		return parseModify(req, args)
	case "pin", "pin-range", "pin-range-add", "mark-range", "bookmark-range", "range-pin",
		"keep", "keep-range", "clip-range", "bookmark",
		"hold", "hold-range", "reserve", "reserve-range", "retain-range", "retain-range-add":
		return parsePinCreate(req, args)
	case "pins", "pin-list", "pin-ranges", "mark-ranges", "bookmark-ranges", "range-pins",
		"keeps", "keep-list", "bookmarks",
		"holds", "reserves", "retain-ranges":
		return parsePinList(req, args)
	case "pin-get", "pin-info", "keep-get", "mark-range-get", "hold-get", "reserve-get",
		"retain-range-get", "bookmark-range-get":
		return parsePinGet(req, args)
	case "unpin", "pin-remove", "pin-delete", "pin-release", "release-pin", "drop-pin", "delete-pin",
		"unkeep", "keep-remove", "hold-remove", "reserve-remove",
		"retain-range-remove", "retain-range-delete":
		return parsePinRemove(req, args)
	default:
		return req, fmt.Errorf("unknown operation %q", op)
	}
	return req, nil
}

func parseStart(req local.Request, args []string) (local.Request, error) {
	flags := flag.NewFlagSet("start", flag.ContinueOnError)
	name := flags.String("name", "", "session label")
	rows := flags.Uint("rows", 0, "terminal rows")
	cols := flags.Uint("cols", 0, "terminal columns")
	mode := flags.String("mode", "", "cooked, raw, or quiet")
	profile := flags.String("profile", "", "predefined service launch settings")
	dir := flags.String("dir", "", "working directory")
	retention := flags.Int("retention", 0, "session retention budget in bytes")
	pinLimit := flags.Int("pin-limit", 0, "capacity for pinned marker ranges in bytes (defaults to retention)")
	pinCapacity := flags.Int("pin-capacity", 0, "alias for -pin-limit")
	if err := flags.Parse(args); err != nil {
		return req, err
	}
	if *name == "" || flags.NArg() == 0 && *profile == "" {
		return req, errors.New("usage: start -name NAME [flags] -- PROGRAM [ARGS...]")
	}
	if *rows > 500 || *cols > 1000 {
		return req, errors.New("invalid terminal dimensions")
	}
	req.Name, req.Mode, req.Dir, req.Retention = *name, *mode, *dir, *retention
	req.PinLimit = *pinLimit
	if req.PinLimit == 0 {
		req.PinCapacity = *pinCapacity
	}
	req.Rows, req.Cols, req.Argv = uint16(*rows), uint16(*cols), flags.Args()
	req.Profile = *profile
	return req, nil
}

func parseRead(req local.Request, args []string) (local.Request, error) {
	flags := flag.NewFlagSet(req.Op, flag.ContinueOnError)
	archived := flags.Bool("archived", false, "read a sealed recording")
	from := flags.Uint64("from", 0, "first event")
	tail := flags.Bool("tail", false, "watch only new events")
	offset := flags.Uint64("offset", 0, "starting output byte")
	byteEnd := flags.Uint64("byte-end", 0, "end output stream before this byte offset")
	limit := flags.Int("limit", 0, "maximum data or events")
	interval := flags.Int("interval", 0, "timeline interval in milliseconds")
	before := flags.Uint64("before", 0, "stop playback before this event")
	speed := flags.Float64("speed", 1, "playback speed multiplier")
	againstArchive := flags.Bool("against-archive", false, "compare against an archive")
	preview := flags.Bool("preview", false, "include line differences in the comparison")
	if err := flags.Parse(args); err != nil {
		return req, err
	}
	if flags.NArg() == 0 {
		return req, errors.New("session or archive identifier is required")
	}
	req.ID, req.Archived, req.Limit = flags.Arg(0), *archived, *limit
	req.From, req.Tail, req.Interval = *from, *tail, *interval
	if req.Op == "play" {
		req.Before, req.Speed = *before, *speed
	}
	flags.Visit(func(f *flag.Flag) {
		if f.Name == "offset" {
			req.Offset = offset
		}
		if f.Name == "byte-end" {
			req.ByteEnd = byteEnd
		}
	})
	switch req.Op {
	case "search":
		if flags.NArg() != 2 {
			return req, errors.New("search requires a text pattern")
		}
		req.Data = []byte(flags.Arg(1))
	case "seek":
		if flags.NArg() != 2 {
			return req, errors.New("seek requires an RFC3339 timestamp")
		}
		at, err := time.Parse(time.RFC3339Nano, flags.Arg(1))
		if err != nil {
			return req, err
		}
		req.At = &at
	case "compare":
		if flags.NArg() != 2 {
			return req, errors.New("compare requires two recording identifiers")
		}
		req.Against, req.AgainstArchived, req.IncludeScreen = flags.Arg(1), *againstArchive, *preview
	default:
		if flags.NArg() != 1 {
			return req, fmt.Errorf("unexpected arguments for %s", req.Op)
		}
	}
	return req, nil
}

func parseGroup(req local.Request, args []string) (local.Request, error) {
	flags := flag.NewFlagSet("watch-many", flag.ContinueOnError)
	tail := flags.Bool("tail", false, "only new events from each terminal")
	if err := flags.Parse(args); err != nil {
		return req, err
	}
	if flags.NArg() == 0 {
		return req, errors.New("watch-many requires at least one session name or identifier")
	}
	for _, name := range flags.Args() {
		req.Members = append(req.Members, local.WatchMember{ID: name, Tail: *tail})
	}
	return req, nil
}

func parseModify(req local.Request, args []string) (local.Request, error) {
	flags := flag.NewFlagSet(req.Op, flag.ContinueOnError)
	rows := flags.Uint("rows", 0, "terminal rows")
	cols := flags.Uint("cols", 0, "terminal columns")
	foreground := flags.Bool("foreground", false, "signal current foreground group")
	ms := flags.Int("ms", 0, "wait timeout in milliseconds")
	bytes := flags.Int("bytes", 0, "retention budget in bytes")
	archive := flags.String("as", "", "archive label")
	line := flags.Bool("line", false, "append a newline to input")
	if err := flags.Parse(args); err != nil {
		return req, err
	}
	if flags.NArg() == 0 {
		return req, errors.New("session identifier is required")
	}
	req.ID = flags.Arg(0)
	req.Timeout, req.Retention, req.Archive = *ms, *bytes, *archive
	args = flags.Args()[1:]
	switch req.Op {
	case "send", "mark":
		if len(args) == 0 {
			return req, errors.New("text is required")
		}
		text := strings.Join(args, " ")
		if req.Op == "send" {
			req.Data = []byte(text)
			if *line {
				req.Data = append(req.Data, '\n')
			}
		} else {
			req.Message = text
		}
	case "resize":
		if *rows == 0 || *rows > 500 || *cols == 0 || *cols > 1000 || len(args) != 0 {
			return req, errors.New("resize requires -rows and -cols")
		}
		req.Rows, req.Cols = uint16(*rows), uint16(*cols)
	case "signal":
		if len(args) != 1 {
			return req, errors.New("signal requires a signal name")
		}
		req.Signal, req.Foreground = args[0], *foreground
	default:
		if len(args) != 0 {
			return req, fmt.Errorf("unexpected arguments for %s", req.Op)
		}
	}
	return req, nil
}

func parsePinCreate(req local.Request, args []string) (local.Request, error) {
	flags := flag.NewFlagSet(req.Op, flag.ContinueOnError)
	from := flags.Uint64("from", 0, "sequence of the first boundary mark")
	to := flags.Uint64("to", 0, "sequence of the second boundary mark")
	fromSeq := flags.Uint64("from-seq", 0, "alias for -from")
	toSeq := flags.Uint64("to-seq", 0, "alias for -to")
	name := flags.String("name", "", "optional label for the retained range")
	markFrom := flags.String("mark-from", "", "resolve the start boundary by mark message")
	markTo := flags.String("mark-to", "", "resolve the end boundary by mark message")
	if err := flags.Parse(args); err != nil {
		return req, err
	}
	if flags.NArg() != 1 {
		return req, errors.New("usage: ctl pin SESSION -from MARK_SEQ -to MARK_SEQ [-name LABEL]")
	}
	req.ID = flags.Arg(0)
	req.Name = *name
	req.MarkFrom, req.MarkTo = *markFrom, *markTo
	req.From = *from
	if req.From == 0 {
		req.From = *fromSeq
	}
	req.To = *to
	if req.To == 0 {
		req.To = *toSeq
	}
	if (req.From == 0 && req.MarkFrom == "") || (req.To == 0 && req.MarkTo == "") {
		return req, errors.New("pin requires -from/-to mark sequences or -mark-from/-mark-to messages")
	}
	return req, nil
}

func parsePinList(req local.Request, args []string) (local.Request, error) {
	flags := flag.NewFlagSet(req.Op, flag.ContinueOnError)
	if err := flags.Parse(args); err != nil {
		return req, err
	}
	if flags.NArg() != 1 {
		return req, errors.New("usage: ctl pins SESSION")
	}
	req.ID = flags.Arg(0)
	return req, nil
}

func parsePinTarget(req local.Request, args []string, usage string) (local.Request, error) {
	flags := flag.NewFlagSet(req.Op, flag.ContinueOnError)
	pinID := flags.String("pin", "", "retained range identifier")
	if err := flags.Parse(args); err != nil {
		return req, err
	}
	switch flags.NArg() {
	case 1:
		req.ID = flags.Arg(0)
		req.PinID = *pinID
	case 2:
		req.ID = flags.Arg(0)
		req.PinID = flags.Arg(1)
	default:
		return req, errors.New(usage)
	}
	if req.PinID == "" {
		return req, errors.New(usage)
	}
	return req, nil
}

func parsePinGet(req local.Request, args []string) (local.Request, error) {
	return parsePinTarget(req, args, "usage: ctl pin-get SESSION PIN_ID")
}

func parsePinRemove(req local.Request, args []string) (local.Request, error) {
	return parsePinTarget(req, args, "usage: ctl unpin SESSION PIN_ID")
}
