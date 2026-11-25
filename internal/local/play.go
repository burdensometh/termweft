package local

import (
	"bufio"
	"context"
	"errors"
	"net"
	"time"

	"termweft/internal/replay"
)

func (s *Server) play(ctx context.Context, conn net.Conn, reader *bufio.Reader, request Request) {
	recording, err := s.Manager.Recording(request.ID, request.Archived)
	if err != nil {
		s.send(conn, Reply{Kind: "error", Error: problemFor(err)})
		return
	}
	speed := request.Speed
	if speed == 0 {
		speed = 1
	}
	options := replay.PlayOptions{From: request.From, Before: request.Before, Speed: speed,
		MaxPause: time.Duration(defaultNumber(request.Interval, 1500)) * time.Millisecond}
	span, err := replay.PlanPlayback(recording.View, options)
	if err != nil {
		s.send(conn, Reply{Kind: "error", Error: problemFor(err)})
		return
	}
	if err := s.send(conn, Reply{OK: true, Kind: "play-attached", Result: span}); err != nil {
		return
	}
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	go func() {
		reader.ReadByte()
		cancel()
	}()
	next, err := replay.Play(ctx, recording.View, options, func(event replay.PlayFrame) error {
		return s.send(conn, Reply{OK: true, Kind: "frame", Result: event})
	})
	if errors.Is(err, context.Canceled) {
		return
	}
	if err != nil {
		s.send(conn, Reply{Kind: "error", Error: problemFor(err)})
		return
	}
	s.send(conn, Reply{OK: true, Kind: "end", Result: ObserverEnd{
		Reason: "played", Next: next, Bounds: span.Bounds,
	}})
}
