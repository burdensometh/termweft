package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"os"
	"time"

	"termweft/internal/capture"
	"termweft/internal/local"
	"termweft/internal/replay"
)

func offline(ctx context.Context, args []string) error {
	flags := flag.NewFlagSet("archive", flag.ContinueOnError)
	dir := flags.String("dir", "", "private directory containing recordings")
	offset := flags.Uint64("offset", 0, "byte offset for extract")
	count := flags.Int("count", 65536, "maximum bytes for extract")
	interval := flags.Duration("interval", 200*time.Millisecond, "timeline time bucket")
	targetDir := flags.String("target", "", "destination directory for a verified copy")
	targetID := flags.String("as", "", "destination recording identifier")
	if err := flags.Parse(args); err != nil {
		return err
	}
	if *dir == "" || flags.NArg() == 0 || flags.NArg() > 2 {
		return errors.New("usage: archive -dir DIR [flags] OPERATION [ID]")
	}
	store, err := capture.OpenStore(*dir)
	if err != nil {
		return err
	}
	enc := json.NewEncoder(os.Stdout)
	op, id := flags.Arg(0), flags.Arg(1)
	if op == "audit" && id == "" {
		report, err := store.Audit(ctx)
		if err != nil {
			return err
		}
		if err := enc.Encode(report); err != nil {
			return err
		}
		if report.Invalid > 0 {
			return errors.New("archive audit found invalid recordings")
		}
		return nil
	}
	if op == "list" && id == "" {
		list, err := store.List()
		if err != nil {
			return err
		}
		return enc.Encode(list)
	}
	if id == "" {
		return errors.New("archive operation requires a recording identifier")
	}
	if op == "staging" {
		item, err := store.Staging(id)
		if err != nil {
			return err
		}
		return enc.Encode(item)
	}
	if op == "copy" {
		if *targetDir == "" {
			return errors.New("archive copy requires -target DIR")
		}
		destination, err := capture.OpenStore(*targetDir)
		if err != nil {
			return err
		}
		copied, err := store.Clone(ctx, id, destination, *targetID)
		if err != nil {
			return err
		}
		return enc.Encode(local.ArchiveReceipt{Header: copied.Header, Digest: copied.Digest})
	}
	file, err := store.Load(id)
	if err != nil {
		return err
	}
	switch op {
	case "info":
		return enc.Encode(local.ArchiveReceipt{Header: file.Header, Digest: file.Digest})
	case "extract":
		start := file.View.Bounds().ByteFloor
		flags.Visit(func(flag *flag.Flag) {
			if flag.Name == "offset" {
				start = *offset
			}
		})
		clip, err := replay.Bytes(file.View, start, *count)
		if err != nil {
			return err
		}
		_, err = os.Stdout.Write(clip.Data)
		return err
	case "screen":
		screen, err := replay.Render(file.View, file.Header.Size)
		if err != nil {
			return err
		}
		return enc.Encode(screen)
	case "timeline":
		timeline, err := replay.Summarize(file.View, *interval)
		if err != nil {
			return err
		}
		return enc.Encode(timeline)
	default:
		return fmt.Errorf("unknown archive operation %q", op)
	}
}
