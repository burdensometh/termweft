package main

import (
	"context"
	"errors"
	"flag"
	"os"
	"path/filepath"
	"strconv"
	"time"

	"termweft/internal/capture"
	"termweft/internal/local"
	"termweft/internal/observe"
	"termweft/internal/session"
)

func runtimeDir() string {
	if dir := os.Getenv("XDG_RUNTIME_DIR"); filepath.IsAbs(dir) {
		return filepath.Join(dir, "termweft")
	}
	return filepath.Join(os.TempDir(), "termweft-"+strconv.Itoa(os.Getuid()))
}

func socketDefault() string {
	if path := os.Getenv("TERMWEFT_SOCKET"); path != "" {
		return path
	}
	return filepath.Join(runtimeDir(), "termweft.sock")
}

func serve(ctx context.Context, args []string) error {
	flags := flag.NewFlagSet("serve", flag.ContinueOnError)
	socket := flags.String("socket", socketDefault(), "absolute socket path")
	archiveDir := flags.String("archives", "", "private archive directory")
	configPath := flags.String("config", "", "service settings JSON")
	if err := flags.Parse(args); err != nil {
		return err
	}
	if flags.NArg() != 0 {
		return errors.New("serve takes only flags")
	}

	settings := serviceDefaults()
	if *configPath != "" {
		if err := readSettings(*configPath, &settings); err != nil {
			return err
		}
	}
	if settings.PinLimit == 0 && settings.PinRetention != 0 {
		settings.PinLimit = settings.PinRetention
	}
	flags.Visit(func(current *flag.Flag) {
		if current.Name == "archives" {
			settings.ArchiveDir = *archiveDir
		}
	})
	if settings.ArchiveDir == "" {
		settings.ArchiveDir = filepath.Join(filepath.Dir(*socket), "archives")
	}
	if !filepath.IsAbs(settings.ArchiveDir) {
		return errors.New("archive directory must be an absolute path")
	}
	manager, err := session.NewManager(session.Config{
		Limit: settings.Retention, PinLimit: settings.PinLimit,
		MaxSessions:   settings.Sessions,
		ObserverQueue: settings.ObserverQueue, ArchiveDir: settings.ArchiveDir,
		WriteTimeout: time.Duration(settings.InputTimeout) * time.Millisecond,
		Profiles:     settings.Profiles,
	})
	if err != nil {
		return err
	}
	server := &local.Server{
		Manager: manager, Path: *socket, MaxClients: settings.Clients,
		ReplyTimeout: time.Duration(settings.ReplyTimeout) * time.Millisecond,
	}
	err = server.Serve(ctx)
	drain, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	return errors.Join(err, manager.Close(drain))
}

type settings struct {
	Retention     int                        `json:"retention"`
	PinLimit      int                        `json:"pin_limit"`
	PinRetention  int                        `json:"pin_retention"`
	Sessions      int                        `json:"sessions"`
	ObserverQueue int                        `json:"observer_queue"`
	InputTimeout  int                        `json:"input_timeout_ms"`
	ReplyTimeout  int                        `json:"reply_timeout_ms"`
	Clients       int                        `json:"clients"`
	ArchiveDir    string                     `json:"archive_dir"`
	Profiles      map[string]session.Profile `json:"profiles"`
}

func serviceDefaults() settings {
	return settings{
		Retention: capture.DefaultLimit, Sessions: 48, ObserverQueue: observe.DefaultQueue,
		InputTimeout: 1500, ReplyTimeout: 4000, Clients: 128,
	}
}
