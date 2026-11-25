package local

import (
	"errors"
	"fmt"
	"io/fs"
	"net"
	"os"
	"path/filepath"
	"syscall"
	"time"
)

type endpoint struct {
	net.Listener
	guard *os.File
}

func prepareEndpoint(path string) (*endpoint, error) {
	if !filepath.IsAbs(path) || len(path) >= 104 {
		return nil, errors.New("socket path must be absolute and less than 104 bytes")
	}
	dir := filepath.Dir(path)
	if err := os.MkdirAll(dir, 0700); err != nil {
		return nil, err
	}
	info, err := os.Stat(dir)
	if err != nil {
		return nil, err
	}
	meta, ok := info.Sys().(*syscall.Stat_t)
	if !info.IsDir() || info.Mode().Perm()&0077 != 0 || !ok || meta.Uid != uint32(os.Getuid()) {
		return nil, errors.New("socket directory must be private and owned by the current user")
	}
	guard, err := os.OpenFile(path+".lock", os.O_CREATE|os.O_RDWR|syscall.O_NOFOLLOW, 0600)
	if err != nil {
		return nil, err
	}
	if err := checkGuard(guard); err != nil {
		guard.Close()
		return nil, err
	}
	if err := clearSocket(path); err != nil {
		guard.Close()
		return nil, err
	}
	listener, err := net.ListenUnix("unix", &net.UnixAddr{Name: path, Net: "unix"})
	if err != nil {
		guard.Close()
		return nil, err
	}
	if err := os.Chmod(path, 0600); err != nil {
		listener.Close()
		guard.Close()
		return nil, err
	}
	return &endpoint{Listener: listener, guard: guard}, nil
}

func checkGuard(guard *os.File) error {
	info, err := guard.Stat()
	if err != nil {
		return err
	}
	if !info.Mode().IsRegular() {
		return errors.New("socket lock is not a regular file")
	}
	if err := syscall.Flock(int(guard.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		return fmt.Errorf("lock local endpoint: %w", err)
	}
	return nil
}

func clearSocket(path string) error {
	info, err := os.Lstat(path)
	if errors.Is(err, fs.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	if info.Mode()&os.ModeSocket == 0 {
		return errors.New("endpoint path is occupied by a non-socket file")
	}
	client, err := net.DialTimeout("unix", path, 500*time.Millisecond)
	if err == nil {
		client.Close()
		return errors.New("endpoint is accepting connections")
	}
	if !errors.Is(err, syscall.ECONNREFUSED) && !errors.Is(err, fs.ErrNotExist) {
		return fmt.Errorf("check stale endpoint: %w", err)
	}
	if err := os.Remove(path); !errors.Is(err, fs.ErrNotExist) {
		return err
	}
	return nil
}

func (e *endpoint) Close() error {
	return errors.Join(e.Listener.Close(), e.guard.Close())
}
