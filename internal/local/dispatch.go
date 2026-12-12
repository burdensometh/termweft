package local

import (
	"context"
	"errors"
	"fmt"
	"time"

	"termweft/internal/capture"
	"termweft/internal/pty"
	"termweft/internal/replay"
	"termweft/internal/session"
)

func (s *Server) dispatch(ctx context.Context, req Request) (any, error) {
	switch req.Op {
	case "ping":
		return map[string]string{"protocol": Protocol, "transport": "unix", "terminal": "linux-pty"}, nil
	case "start":
		pinLimit := req.PinLimit
		if pinLimit == 0 {
			pinLimit = req.PinCapacity
		}
		if pinLimit == 0 {
			pinLimit = req.KeepLimit
		}
		run, err := s.Manager.Start(session.Start{
			Name: req.Name, Argv: req.Argv, Dir: req.Dir, Env: req.Env,
			Size: capture.Size{Rows: req.Rows, Cols: req.Cols}, Mode: pty.Mode(req.Mode),
			Limit: req.Retention, PinLimit: pinLimit, Profile: req.Profile,
		})
		if err != nil {
			return nil, err
		}
		return run.Status(), nil
	case "list":
		return s.Manager.List(), nil
	case "overview":
		return s.Manager.Overview(), nil
	case "profiles":
		return s.Manager.Profiles(), nil
	case "forget":
		return s.Manager.Forget(req.ID)
	case "archives":
		return s.Manager.Archives()
	case "audit":
		return s.Manager.Audit(ctx)
	case "export":
		archive, err := s.Manager.Export(req.ID, req.Archive)
		if err != nil {
			return nil, err
		}
		return ArchiveReceipt{Header: archive.Header, Digest: archive.Digest}, nil
	case "events", "bytes", "search", "screen", "timeline", "seek", "archive-info", "compare", "account":
		return s.replay(req)
	case "status", "wait", "send", "resize", "mark", "signal", "term", "retain", "metrics",
		"pin", "pin-range", "pin-range-add", "mark-range", "bookmark-range", "range-pin",
		"keep", "keep-range", "clip-range", "bookmark",
		"hold", "hold-range", "reserve", "reserve-range", "stash-range", "preserve-range", "anchor-range",
		"retain-range", "retain-range-add",
		"pins", "pin-list", "pin-ranges", "mark-ranges", "bookmark-ranges", "range-pins",
		"keeps", "keep-list", "bookmarks",
		"holds", "reserves", "stashes", "preserves", "anchors", "retain-ranges",
		"pin-get", "pin-info", "keep-get", "mark-range-get", "hold-get", "reserve-get",
		"retain-range-get", "bookmark-range-get",
		"unpin", "pin-remove", "pin-delete", "pin-release", "release-pin", "drop-pin", "delete-pin",
		"unkeep", "keep-remove", "hold-remove", "reserve-remove",
		"retain-range-remove", "retain-range-delete":
		run, err := s.Manager.Get(req.ID)
		if err != nil {
			return nil, err
		}
		return s.operateRun(ctx, req, run)
	default:
		return nil, fmt.Errorf("unknown operation %q", req.Op)
	}
}

func (s *Server) operateRun(ctx context.Context, req Request, run *session.Run) (any, error) {
	switch req.Op {
	case "status":
		return run.Status(), nil
	case "metrics":
		return run.Metrics(), nil
	case "wait":
		ms := req.Timeout
		if ms == 0 {
			ms = 10000
		}
		if ms < 1 || ms > 120000 {
			return nil, errors.New("wait timeout must be 1..120000ms")
		}
		ctx, cancel := context.WithTimeout(ctx, time.Duration(ms)*time.Millisecond)
		defer cancel()
		return run.Wait(ctx)
	case "send":
		return run.Send(req.Data)
	case "resize":
		return run.Resize(capture.Size{Rows: req.Rows, Cols: req.Cols})
	case "mark":
		return run.Mark(req.Message)
	case "signal":
		return run.Signal(req.Signal, req.Foreground)
	case "term":
		return run.Terminal()
	case "retain":
		return run.Limit(req.Retention)
	case "pin", "pin-range", "pin-range-add", "mark-range", "bookmark-range", "range-pin",
		"keep", "keep-range", "clip-range", "bookmark",
		"hold", "hold-range", "reserve", "reserve-range", "stash-range", "preserve-range", "anchor-range",
		"retain-range", "retain-range-add":
		return handlePinCreate(run, req)
	case "pins", "pin-list", "pin-ranges", "mark-ranges", "bookmark-ranges", "range-pins",
		"keeps", "keep-list", "bookmarks",
		"holds", "reserves", "stashes", "preserves", "anchors", "retain-ranges":
		return handlePinList(run)
	case "pin-get", "pin-info", "keep-get", "mark-range-get", "hold-get", "reserve-get",
		"retain-range-get", "bookmark-range-get":
		return handlePinGet(run, req)
	case "unpin", "pin-remove", "pin-delete", "pin-release", "release-pin", "drop-pin", "delete-pin",
		"unkeep", "keep-remove", "hold-remove", "reserve-remove",
		"retain-range-remove", "retain-range-delete":
		return handlePinRemove(run, req)
	default:
		return nil, errors.New("unknown session operation")
	}
}

func (s *Server) replay(req Request) (any, error) {
	if req.Op == "archive-info" {
		req.Archived = true
	}
	recording, err := s.Manager.Recording(req.ID, req.Archived)
	if err != nil {
		return nil, err
	}
	view := recording.Reader
	if view == nil {
		view = recording.View
	}
	switch req.Op {
	case "events":
		return view.Page(req.From, defaultNumber(req.Limit, 128))
	case "bytes":
		return replay.Bytes(view, offsetFor(view, req.Offset), defaultNumber(req.Limit, 65536))
	case "search":
		return replay.Search(view, offsetFor(view, req.Offset), req.Data, defaultNumber(req.Limit, 30))
	case "compare":
		other, err := s.Manager.Recording(req.Against, req.AgainstArchived)
		if err != nil {
			return nil, err
		}
		otherView := other.Reader
		if otherView == nil {
			otherView = other.View
		}
		return replay.Compare(view, otherView, replay.CompareOptions{
			Offset: req.Offset, Limit: req.Limit, LeftSize: recording.Header.Size,
			RightSize: other.Header.Size, IncludeScreen: req.IncludeScreen,
		})
	case "screen":
		return replay.RenderPreview(view, recording.Header.Size, req.Limit)
	case "timeline":
		return replay.Summarize(view, time.Duration(defaultNumber(req.Interval, 200))*time.Millisecond)
	case "account":
		return replay.Account(view)
	case "seek":
		if req.At == nil {
			return nil, errors.New("seek requires a timestamp")
		}
		return replay.Seek(view, *req.At)
	case "archive-info":
		return ArchiveReceipt{Header: recording.Header, Digest: recording.Digest}, nil
	default:
		return nil, errors.New("unknown replay operation")
	}
}

func offsetFor(view capture.Reader, offset *uint64) uint64 {
	if offset != nil {
		return *offset
	}
	return view.Bounds().ByteFloor
}

func defaultNumber(value, fallback int) int {
	if value == 0 {
		return fallback
	}
	return value
}
