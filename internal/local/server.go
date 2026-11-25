package local

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net"
	"sync"
	"time"

	"termweft/internal/observe"
	"termweft/internal/session"
)

var contextDeadline = context.DeadlineExceeded

type Server struct {
	Manager      *session.Manager
	Path         string
	MaxClients   int
	ReplyTimeout time.Duration

	mu      sync.Mutex
	clients map[net.Conn]struct{}
	wg      sync.WaitGroup
}

func (s *Server) Serve(ctx context.Context) error {
	if s.Manager == nil || s.MaxClients < 1 || s.MaxClients > 1024 ||
		s.ReplyTimeout < 100*time.Millisecond || s.ReplyTimeout > time.Minute {
		return errors.New("invalid server configuration")
	}
	listener, err := prepareEndpoint(s.Path)
	if err != nil {
		return err
	}
	defer listener.Close()
	s.clients = make(map[net.Conn]struct{})
	gate := make(chan struct{}, s.MaxClients)

	quit := make(chan struct{})
	go func() {
		select {
		case <-ctx.Done():
			listener.Listener.Close()
		case <-quit:
		}
	}()
	defer close(quit)

	var acceptErr error
	for {
		conn, err := listener.Accept()
		if err != nil {
			if ctx.Err() == nil {
				acceptErr = err
			}
			break
		}
		select {
		case gate <- struct{}{}:
			s.mu.Lock()
			s.clients[conn] = struct{}{}
			s.mu.Unlock()
			s.wg.Add(1)
			go s.serveClient(ctx, conn, gate)
		default:
			conn.Close()
		}
	}
	s.mu.Lock()
	for client := range s.clients {
		client.Close()
	}
	s.mu.Unlock()
	s.wg.Wait()
	return acceptErr
}

func (s *Server) serveClient(ctx context.Context, conn net.Conn, gate chan struct{}) {
	defer func() {
		conn.Close()
		s.mu.Lock()
		delete(s.clients, conn)
		s.mu.Unlock()
		<-gate
		s.wg.Done()
	}()
	reader := bufio.NewReaderSize(conn, 8192)
	if err := conn.SetReadDeadline(time.Now().Add(5 * time.Second)); err != nil {
		return
	}
	request, err := readRequest(reader)
	if err != nil {
		if !errors.Is(err, io.EOF) {
			s.send(conn, Reply{Kind: "error", Error: &Problem{Code: "bad_request", Message: err.Error()}})
		}
		return
	}
	conn.SetReadDeadline(time.Time{})
	switch request.Op {
	case "watch":
		s.watch(ctx, conn, reader, request)
		return
	case "watch-many":
		s.watchMany(ctx, conn, reader, request)
		return
	case "play":
		s.play(ctx, conn, reader, request)
		return
	case "output":
		s.output(ctx, conn, reader, request)
		return
	}
	result, err := s.dispatch(ctx, request)
	if err != nil {
		s.send(conn, Reply{Kind: "error", Error: problemFor(err)})
	} else {
		s.send(conn, Reply{OK: true, Kind: "result", Result: result})
	}
}

func (s *Server) send(conn net.Conn, value Reply) error {
	if err := conn.SetWriteDeadline(time.Now().Add(s.ReplyTimeout)); err != nil {
		return err
	}
	return json.NewEncoder(conn).Encode(value)
}

func (s *Server) watch(ctx context.Context, conn net.Conn, reader *bufio.Reader, req Request) {
	if req.Tail && req.From != 0 {
		s.send(conn, Reply{Kind: "error", Error: problemFor(errors.New("watch accepts from or tail"))})
		return
	}
	run, err := s.Manager.Get(req.ID)
	if err != nil {
		s.send(conn, Reply{Kind: "error", Error: problemFor(err)})
		return
	}
	sub, report, err := run.Attach(req.From, req.Tail)
	if err != nil {
		s.send(conn, Reply{Kind: "error", Error: problemFor(err)})
		return
	}
	defer sub.Close()

	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	go func() {
		reader.ReadByte()
		cancel()
	}()
	if err := s.send(conn, Reply{OK: true, Kind: "attached", Result: ObserverStart{ID: run.Status().ID, Report: report}}); err != nil {
		return
	}
	for {
		event, err := sub.Next(ctx)
		if errors.Is(err, context.Canceled) {
			return
		}
		if err != nil {
			reason := "finished"
			if errors.Is(err, observe.ErrLagged) {
				reason = "lagged"
			} else if !errors.Is(err, observe.ErrEnded) {
				s.send(conn, Reply{Kind: "error", Error: problemFor(err)})
				return
			}
			end := ObserverEnd{Reason: reason, Next: sub.Cursor(), Bounds: run.Status().Bounds}
			s.send(conn, Reply{OK: true, Kind: "end", Result: end})
			return
		}
		if err := s.send(conn, Reply{OK: true, Kind: "event", Result: event}); err != nil {
			return
		}
	}
}
