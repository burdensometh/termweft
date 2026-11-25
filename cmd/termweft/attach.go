package main

import (
	"bufio"
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"

	"termweft/internal/capture"
	"termweft/internal/local"
	"termweft/internal/session"
)

func attach(ctx context.Context, args []string) error {
	flags := flag.NewFlagSet("attach", flag.ContinueOnError)
	socket := flags.String("socket", socketDefault(), "socket path")
	from := flags.Uint64("from", 0, "starting event sequence")
	tail := flags.Bool("tail", false, "skip existing history")
	input := flags.Bool("input", false, "send lines from stdin to the active terminal")
	if err := flags.Parse(args); err != nil {
		return err
	}
	if flags.NArg() != 1 {
		return errors.New("attach requires one session name or identifier")
	}
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	client := local.Client{Path: *socket}
	stream, err := client.Open(ctx, local.Request{Op: "watch", ID: flags.Arg(0), From: *from, Tail: *tail})
	if err != nil {
		return err
	}
	defer stream.Close()
	start, err := stream.Next()
	if err != nil {
		return err
	}
	var ack local.ObserverStart
	if err := start.Decode(&ack); err != nil {
		return err
	}
	if *input {
		go func() {
			if err := copyLines(ctx, client, ack.ID, os.Stdin); err != nil && ctx.Err() == nil {
				fmt.Fprintln(os.Stderr, "input:", err)
			}
		}()
	}
	return writeTerminal(stream, os.Stdout, os.Stderr)
}

func copyLines(ctx context.Context, client local.Client, id string, input io.Reader) error {
	reader := bufio.NewReaderSize(input, 16384)
	for {
		line, err := reader.ReadSlice('\n')
		if err != nil && !errors.Is(err, io.EOF) && !errors.Is(err, bufio.ErrBufferFull) {
			return err
		}
		if len(line) != 0 {
			var result session.InputResult
			if err := client.Do(ctx, local.Request{Op: "send", ID: id, Data: line}, &result); err != nil {
				return err
			}
			if result.Error != "" || result.Accepted != len(line) {
				return fmt.Errorf("wrote %d of %d bytes: %s", result.Accepted, len(line), result.Error)
			}
		}
		if errors.Is(err, io.EOF) {
			return nil
		}
	}
}

func writeTerminal(wire *local.Stream, output, diagnostics io.Writer) error {
	for {
		message, err := wire.Next()
		if err != nil {
			return err
		}
		switch message.Kind {
		case "event":
			var event capture.Event
			if err := message.Decode(&event); err != nil {
				return err
			}
			if event.Kind == capture.Output {
				if _, err := output.Write(event.Data); err != nil {
					return err
				}
			} else if event.Kind == capture.Exit {
				fmt.Fprintf(diagnostics, "\n[exit %d]\n", event.Result.Code)
			}
		case "end":
			var end local.ObserverEnd
			if err := message.Decode(&end); err != nil {
				return err
			}
			if end.Reason != "finished" {
				return fmt.Errorf("observer %s; next event %d", end.Reason, end.Next)
			}
			return nil
		default:
			if message.Error != nil {
				return message.Error
			}
			return fmt.Errorf("unexpected response %q", message.Kind)
		}
	}
}
