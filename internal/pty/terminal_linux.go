package pty

import (
	"errors"
	"fmt"
	"os"
	"runtime"
	"strconv"
	"syscall"
	"unsafe"

	"termweft/internal/capture"
)

type terminalSize struct {
	rows   uint16
	cols   uint16
	xpixel uint16
	ypixel uint16
}

func ioctl(file *os.File, request uintptr, value unsafe.Pointer) error {
	raw, err := file.SyscallConn()
	if err != nil {
		return err
	}
	var ioctlErr syscall.Errno
	err = raw.Control(func(fd uintptr) {
		_, _, ioctlErr = syscall.Syscall(syscall.SYS_IOCTL, fd, request, uintptr(value))
	})
	runtime.KeepAlive(value)
	if err != nil {
		return err
	}
	if ioctlErr != 0 {
		return ioctlErr
	}
	return nil
}

func GetSize(file *os.File) (capture.Size, error) {
	var size terminalSize
	if err := ioctl(file, syscall.TIOCGWINSZ, unsafe.Pointer(&size)); err != nil {
		return capture.Size{}, fmt.Errorf("read terminal size: %w", err)
	}
	return capture.Size{Rows: size.rows, Cols: size.cols}, nil
}

func SetSize(file *os.File, dimensions capture.Size) error {
	if err := dimensions.Validate(); err != nil {
		return err
	}
	size := terminalSize{rows: dimensions.Rows, cols: dimensions.Cols}
	if err := ioctl(file, syscall.TIOCSWINSZ, unsafe.Pointer(&size)); err != nil {
		return fmt.Errorf("set terminal size: %w", err)
	}
	return nil
}

type Mode string

const (
	Cooked Mode = "cooked"
	Raw    Mode = "raw"
	Quiet  Mode = "quiet"
)

func ParseMode(name string) (Mode, error) {
	mode := Mode(name)
	switch mode {
	case "":
		return Cooked, nil
	case Cooked, Raw, Quiet:
		return mode, nil
	default:
		return "", fmt.Errorf("unknown terminal mode %q", name)
	}
}

type Attributes struct {
	Echo           bool `json:"echo"`
	Canonical      bool `json:"canonical"`
	Signals        bool `json:"signals"`
	ConvertNewline bool `json:"convert_newline"`
	PostProcess    bool `json:"post_process"`
}

func GetAttributes(file *os.File) (Attributes, error) {
	var settings syscall.Termios
	if err := ioctl(file, syscall.TCGETS, unsafe.Pointer(&settings)); err != nil {
		return Attributes{}, fmt.Errorf("read terminal attributes: %w", err)
	}
	return Attributes{
		Echo:           settings.Lflag&syscall.ECHO != 0,
		Canonical:      settings.Lflag&syscall.ICANON != 0,
		Signals:        settings.Lflag&syscall.ISIG != 0,
		ConvertNewline: settings.Iflag&syscall.ICRNL != 0,
		PostProcess:    settings.Oflag&syscall.OPOST != 0,
	}, nil
}

func SetMode(file *os.File, mode Mode) error {
	if mode == Cooked {
		return nil
	}
	var settings syscall.Termios
	if err := ioctl(file, syscall.TCGETS, unsafe.Pointer(&settings)); err != nil {
		return fmt.Errorf("read terminal mode: %w", err)
	}
	settings.Lflag &^= syscall.ECHO | syscall.ECHONL
	if mode == Raw {
		settings.Lflag &^= syscall.ICANON | syscall.ISIG | syscall.IEXTEN
		settings.Iflag &^= syscall.BRKINT | syscall.ICRNL | syscall.INPCK |
			syscall.ISTRIP | syscall.IXON | syscall.PARMRK | syscall.INLCR | syscall.IGNCR
		settings.Oflag &^= syscall.OPOST
		settings.Cflag &^= syscall.CSIZE | syscall.PARENB
		settings.Cflag |= syscall.CS8
		settings.Cc[syscall.VMIN] = 1
		settings.Cc[syscall.VTIME] = 0
	}
	if err := ioctl(file, syscall.TCSETS, unsafe.Pointer(&settings)); err != nil {
		return fmt.Errorf("apply terminal mode: %w", err)
	}
	return nil
}

func openPair(size capture.Size, mode Mode) (*os.File, *os.File, error) {
	fd, err := syscall.Open("/dev/ptmx", syscall.O_RDWR|syscall.O_NOCTTY|syscall.O_CLOEXEC|syscall.O_NONBLOCK, 0)
	if err != nil {
		return nil, nil, fmt.Errorf("open PTY master: %w", err)
	}
	master := os.NewFile(uintptr(fd), "ptmx")
	slave, err := openSlave(master)
	if err != nil {
		master.Close()
		return nil, nil, err
	}
	if err := errors.Join(SetSize(slave, size), SetMode(slave, mode)); err != nil {
		slave.Close()
		master.Close()
		return nil, nil, err
	}
	return master, slave, nil
}

func openSlave(master *os.File) (*os.File, error) {
	var locked int32
	if err := ioctl(master, syscall.TIOCSPTLCK, unsafe.Pointer(&locked)); err != nil {
		return nil, fmt.Errorf("unlock PTY pair: %w", err)
	}
	var number uint32
	if err := ioctl(master, syscall.TIOCGPTN, unsafe.Pointer(&number)); err != nil {
		return nil, fmt.Errorf("resolve PTY slave: %w", err)
	}
	slave, err := os.OpenFile("/dev/pts/"+strconv.FormatUint(uint64(number), 10),
		os.O_RDWR|syscall.O_NOCTTY, 0)
	if err != nil {
		return nil, fmt.Errorf("open PTY slave: %w", err)
	}
	return slave, nil
}

func foregroundGroup(master *os.File) (int, error) {
	var group int32
	if err := ioctl(master, syscall.TIOCGPGRP, unsafe.Pointer(&group)); err != nil {
		return 0, err
	}
	if group <= 0 {
		return 0, errors.New("terminal has no foreground process group")
	}
	return int(group), nil
}
