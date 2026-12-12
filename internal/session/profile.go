package session

import (
	"errors"
	"fmt"
	"maps"
	"path/filepath"
	"slices"
	"sort"
	"strings"

	"termweft/internal/capture"
	"termweft/internal/pty"
)

type Profile struct {
	Description string            `json:"description,omitempty"`
	Argv        []string          `json:"argv,omitempty"`
	Dir         string            `json:"dir,omitempty"`
	Env         map[string]string `json:"env,omitempty"`
	Rows        uint16            `json:"rows,omitempty"`
	Cols        uint16            `json:"cols,omitempty"`
	Mode        pty.Mode          `json:"mode,omitempty"`
	Retention   int               `json:"retention,omitempty"`
	PinLimit    int               `json:"pin_limit,omitempty"`
}

type ProfileInfo struct {
	Name        string       `json:"name"`
	Description string       `json:"description,omitempty"`
	Program     string       `json:"program,omitempty"`
	Size        capture.Size `json:"size"`
	Mode        pty.Mode     `json:"mode,omitempty"`
	Retention   int          `json:"retention,omitempty"`
	PinLimit    int          `json:"pin_limit,omitempty"`
	WorkingDir  string       `json:"working_dir,omitempty"`
	Environment []string     `json:"environment_keys"`
}

func validateProfiles(profiles map[string]Profile) error {
	if len(profiles) > 64 {
		return errors.New("at most 64 launch profiles may be defined")
	}
	for name, profile := range profiles {
		if err := profile.validate(name); err != nil {
			return fmt.Errorf("profile %q: %w", name, err)
		}
	}
	return nil
}

func (p Profile) validate(name string) error {
	if !capture.ValidID(name) {
		return errors.New("invalid profile name")
	}
	if len(p.Description) > 256 || len(p.Argv) > 128 || len(p.Env) > 64 {
		return errors.New("profile entry exceeds size limit")
	}
	if p.Dir != "" && !filepath.IsAbs(p.Dir) {
		return errors.New("profile working directory must be absolute")
	}
	if len(p.Argv) != 0 && p.Argv[0] == "" {
		return errors.New("profile program cannot be empty")
	}
	for _, arg := range p.Argv {
		if strings.ContainsRune(arg, 0) {
			return errors.New("profile argument contains NUL")
		}
	}
	if p.Rows > 500 || p.Cols > 1000 {
		return errors.New("profile terminal dimensions out of range")
	}
	if _, err := pty.ParseMode(string(p.Mode)); err != nil {
		return err
	}
	if p.Retention != 0 {
		if err := capture.ValidateLimit(p.Retention); err != nil {
			return err
		}
	}
	if p.PinLimit != 0 {
		if err := capture.ValidatePinLimit(p.PinLimit); err != nil {
			return err
		}
	}
	return nil
}

func cloneProfiles(profiles map[string]Profile) map[string]Profile {
	copy := make(map[string]Profile, len(profiles))
	for name, profile := range profiles {
		profile.Argv = slices.Clone(profile.Argv)
		profile.Env = maps.Clone(profile.Env)
		copy[name] = profile
	}
	return copy
}

func (m *Manager) prepare(request Start) (Start, error) {
	if request.Profile != "" {
		profile, ok := m.config.Profiles[request.Profile]
		if !ok {
			return request, fmt.Errorf("%w: launch profile %q", ErrNotFound, request.Profile)
		}
		request = profile.merge(request)
	}
	if request.Size.Rows == 0 {
		request.Size.Rows = 24
	}
	if request.Size.Cols == 0 {
		request.Size.Cols = 80
	}
	if request.Limit == 0 {
		request.Limit = m.config.Limit
	}
	return request, nil
}

func (p Profile) merge(request Start) Start {
	if len(request.Argv) == 0 {
		request.Argv = p.Argv
	}
	if request.Dir == "" {
		request.Dir = p.Dir
	}
	if len(p.Env) != 0 {
		environment := maps.Clone(p.Env)
		maps.Copy(environment, request.Env)
		request.Env = environment
	}
	if request.Size.Rows == 0 {
		request.Size.Rows = p.Rows
	}
	if request.Size.Cols == 0 {
		request.Size.Cols = p.Cols
	}
	if request.Mode == "" {
		request.Mode = p.Mode
	}
	if request.Limit == 0 {
		request.Limit = p.Retention
	}
	if request.PinLimit == 0 {
		request.PinLimit = p.PinLimit
	}
	return request
}

func (m *Manager) Profiles() []ProfileInfo {
	profiles := make([]ProfileInfo, 0, len(m.config.Profiles))
	for name, p := range m.config.Profiles {
		entry := ProfileInfo{
			Name: name, Description: p.Description,
			Size: capture.Size{Rows: p.Rows, Cols: p.Cols},
			Mode: p.Mode, Retention: p.Retention, PinLimit: p.PinLimit,
			WorkingDir:  p.Dir,
			Environment: slices.Sorted(maps.Keys(p.Env)),
		}
		if len(p.Argv) != 0 {
			entry.Program = filepath.Base(p.Argv[0])
		}
		if entry.Environment == nil {
			entry.Environment = []string{}
		}
		profiles = append(profiles, entry)
	}
	sort.Slice(profiles, func(i, j int) bool {
		return profiles[i].Name < profiles[j].Name
	})
	return profiles
}
