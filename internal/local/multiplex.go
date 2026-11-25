package local

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"net"
	"sync"

	"termweft/internal/capture"
	"termweft/internal/observe"
	"termweft/internal/session"
)

const MaxWatchMembers = 16

type WatchMember struct {
	ID   string `json:"id"`
	From uint64 `json:"from,omitempty"`
	Tail bool   `json:"tail,omitempty"`
}

type GroupFrame struct {
	Member   string          `json:"member"`
	ID       string          `json:"id,omitempty"`
	Attached *observe.Report `json:"attached,omitempty"`
	Event    *capture.Event  `json:"event,omitempty"`
	End      *ObserverEnd    `json:"end,omitempty"`
	Error    *Problem        `json:"error,omitempty"`
}

type memberReader struct {
	request WatchMember
	run     *session.Run
	sub     *observe.Subscription
}

func validMembers(members []WatchMember) error {
	if len(members) == 0 || len(members) > MaxWatchMembers {
		return fmt.Errorf("watch-many requires 1..%d members", MaxWatchMembers)
	}
	seen := make(map[string]bool, len(members))
	for _, member := range members {
		if len(member.ID) == 0 || member.Tail && member.From != 0 {
			return errors.New("each member needs an ID and accepts from or tail")
		}
		if seen[member.ID] {
			return fmt.Errorf("duplicate member %q", member.ID)
		}
		seen[member.ID] = true
	}
	return nil
}

func (s *Server) watchMany(ctx context.Context, conn net.Conn, input *bufio.Reader, req Request) {
	if err := validMembers(req.Members); err != nil {
		s.send(conn, Reply{Kind: "error", Error: problemFor(err)})
		return
	}
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	go func() {
		input.ReadByte()
		cancel()
	}()
	readers := make([]memberReader, 0, len(req.Members))
	defer func() {
		for _, member := range readers {
			member.sub.Close()
		}
	}()
	ack := make([]GroupFrame, 0, len(req.Members))
	for _, member := range req.Members {
		frame := GroupFrame{Member: member.ID}
		run, err := s.Manager.Get(member.ID)
		if err != nil {
			frame.Error = problemFor(err)
			ack = append(ack, frame)
			continue
		}
		frame.ID = run.Status().ID
		sub, report, err := run.Attach(member.From, member.Tail)
		if err != nil {
			frame.Error = problemFor(err)
		} else {
			frame.Attached = &report
			readers = append(readers, memberReader{request: member, run: run, sub: sub})
		}
		ack = append(ack, frame)
	}
	if err := s.send(conn, Reply{OK: true, Kind: "group-attached", Result: ack}); err != nil {
		return
	}
	group(ctx, readers, func(frame GroupFrame) error {
		return s.send(conn, Reply{OK: true, Kind: "member", Result: frame})
	})
	s.send(conn, Reply{OK: true, Kind: "end", Result: len(readers)})
}

func group(ctx context.Context, readers []memberReader, deliver func(GroupFrame) error) {
	ctx, cancel := context.WithCancel(ctx)
	frames := make(chan GroupFrame)
	var senders sync.WaitGroup
	for _, reader := range readers {
		senders.Add(1)
		go func() {
			defer senders.Done()
			streamMember(ctx, reader, frames)
		}()
	}
	defer func() {
		cancel()
		senders.Wait()
	}()
	go func() {
		senders.Wait()
		close(frames)
	}()
	for frame := range frames {
		if err := deliver(frame); err != nil {
			return
		}
	}
}

func streamMember(ctx context.Context, member memberReader, frames chan<- GroupFrame) {
	id := member.run.Status().ID
	for {
		frame := GroupFrame{ID: id, Member: member.request.ID}
		event, err := member.sub.Next(ctx)
		switch {
		case err == nil:
			frame.Event = &event
		case errors.Is(err, context.Canceled):
			return
		case errors.Is(err, observe.ErrLagged):
			frame.End = &ObserverEnd{Reason: "lagged", Next: member.sub.Cursor(),
				Bounds: member.run.Status().Bounds}
		case errors.Is(err, observe.ErrEnded):
			frame.End = &ObserverEnd{Reason: "finished", Next: member.sub.Cursor(),
				Bounds: member.run.Status().Bounds}
		default:
			frame.Error = problemFor(err)
		}
		select {
		case <-ctx.Done():
			return
		case frames <- frame:
		}
		if err != nil {
			return
		}
	}
}
