package local

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"net"
)

const MaxReply = 64 << 20

type Client struct {
	Path string
}

func (c Client) Do(ctx context.Context, request Request, target any) error {
	switch request.Op {
	case "watch", "watch-many", "play", "output":
		return errors.New("use a stream for this operation")
	}
	stream, err := c.Open(ctx, request)
	if err != nil {
		return err
	}
	defer stream.Close()
	reply, err := stream.Next()
	if err != nil {
		return err
	}
	if target == nil {
		var discarded json.RawMessage
		return reply.Decode(&discarded)
	}
	return reply.Decode(target)
}

type Stream struct {
	conn   net.Conn
	reader *bufio.Reader
	stop   func() bool
}

func (c Client) Open(ctx context.Context, request Request) (*Stream, error) {
	var dialer net.Dialer
	conn, err := dialer.DialContext(ctx, "unix", c.Path)
	if err != nil {
		return nil, err
	}
	stop := context.AfterFunc(ctx, func() { conn.Close() })
	if err := json.NewEncoder(conn).Encode(request); err != nil {
		stop()
		conn.Close()
		return nil, err
	}
	return &Stream{conn: conn, stop: stop, reader: bufio.NewReaderSize(conn, 16384)}, nil
}

func (s *Stream) Next() (Message, error) {
	var message Message
	raw, err := readLine(s.reader, MaxReply)
	if err != nil {
		return message, err
	}
	if err := json.Unmarshal(raw, &message); err != nil {
		return message, err
	}
	if message.Kind == "" {
		return message, errors.New("reply has no message kind")
	}
	if !message.OK && message.Error == nil {
		return message, errors.New("failed reply has no error")
	}
	return message, nil
}

func (s *Stream) Close() error {
	s.stop()
	return s.conn.Close()
}
