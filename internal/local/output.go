package local

import (
	"bufio"
	"context"
	"errors"
	"net"

	"termweft/internal/replay"
)

type OutputChunk struct {
	From uint64 `json:"from"`
	Next uint64 `json:"next"`
	Data []byte `json:"data"`
}

func (s *Server) output(ctx context.Context, conn net.Conn, input *bufio.Reader, req Request) {
	recording, err := s.Manager.Recording(req.ID, req.Archived)
	if err != nil {
		s.send(conn, Reply{Kind: "error", Error: problemFor(err)})
		return
	}
	span, err := replay.PlanOutput(recording.View, req.Offset, req.ByteEnd)
	if err != nil {
		s.send(conn, Reply{Kind: "error", Error: problemFor(err)})
		return
	}
	if err := s.send(conn, Reply{OK: true, Kind: "output-attached", Result: span}); err != nil {
		return
	}
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	go func() {
		input.ReadByte()
		cancel()
	}()

	receipt, err := replay.ExportOutput(ctx, recording.View, span, func(clip replay.Clip) error {
		return s.send(conn, Reply{OK: true, Kind: "chunk", Result: OutputChunk{
			From: clip.From, Next: clip.Next, Data: clip.Data,
		}})
	})
	if errors.Is(err, context.Canceled) {
		return
	}
	if err != nil {
		s.send(conn, Reply{Kind: "error", Error: problemFor(err)})
		return
	}
	s.send(conn, Reply{OK: true, Kind: "end", Result: receipt})
}
