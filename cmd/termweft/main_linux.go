package main

import (
	"context"
	"errors"
	"fmt"
	"os"
	osSignal "os/signal"
	"syscall"
)

const help = "termweft <serve|ctl|rpc|attach|archive|fixture> [options]"

func main() {
	ctx, stop := osSignal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := execute(ctx, os.Args[1:]); err != nil {
		fmt.Fprintln(os.Stderr, "termweft:", err)
		os.Exit(1)
	}
}

func execute(ctx context.Context, args []string) error {
	if len(args) == 0 {
		return errors.New(help)
	}
	switch args[0] {
	case "serve":
		return serve(ctx, args[1:])
	case "ctl":
		return control(ctx, args[1:])
	case "rpc":
		return rpc(ctx, args[1:])
	case "attach":
		return attach(ctx, args[1:])
	case "archive":
		return offline(ctx, args[1:])
	case "fixture":
		return fixture(ctx, args[1:])
	case "help", "-h", "--help":
		fmt.Println(help)
		return nil
	default:
		return fmt.Errorf("unknown command %q; %s", args[0], help)
	}
}
