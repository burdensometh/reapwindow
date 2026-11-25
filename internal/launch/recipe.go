// Package launch owns the closed set of worker recipes and Linux process handles.
package launch

import (
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"strings"
)

type Mode string

const (
	Emit    Mode = "emit"
	Consume Mode = "consume"
	Persist Mode = "persist"
	Relay   Mode = "relay"
)

const (
	MaxBytes    = 8 * 1024 * 1024
	MaxWorkerMS = 12000
	MaxCPU      = 2500
)

// Recipe describes bounded, deterministic synthetic work.
type Recipe struct {
	Mode            Mode   `json:"mode"`
	Marker          string `json:"marker,omitempty"`
	DelayMS         int    `json:"delay_ms,omitempty"`
	CPUMS           int    `json:"cpu_ms,omitempty"`
	StdoutBytes     int    `json:"stdout_bytes,omitempty"`
	StderrBytes     int    `json:"stderr_bytes,omitempty"`
	ChunkBytes      int    `json:"chunk_bytes,omitempty"`
	ChunkDelayMS    int    `json:"chunk_delay_ms,omitempty"`
	WriteBytes      int    `json:"write_bytes,omitempty"`
	TailDelayMS     int    `json:"tail_delay_ms,omitempty"`
	TailBytes       int    `json:"tail_bytes,omitempty"`
	TailStderrBytes int    `json:"tail_stderr_bytes,omitempty"`
	ChildCPUMS      int    `json:"child_cpu_ms,omitempty"`
	ExitCode        int    `json:"exit_code,omitempty"`
	IgnoreTerm      bool   `json:"ignore_term,omitempty"`
}

func (r Recipe) Validate() error {
	switch r.Mode {
	case Emit, Consume, Persist, Relay:
	default:
		return fmt.Errorf("unknown worker mode %q", r.Mode)
	}

	if len(r.Marker) > 48 {
		return errors.New("marker exceeds 48 bytes")
	}
	for _, ch := range r.Marker {
		if !(ch >= 'a' && ch <= 'z' || ch >= 'A' && ch <= 'Z' || ch >= '0' && ch <= '9' || strings.ContainsRune("._-", ch)) {
			return errors.New("marker may use ASCII letters, digits, dot, underscore or dash")
		}
	}

	bounds := []struct {
		name  string
		value int
		max   int
	}{
		{"delay_ms", r.DelayMS, MaxWorkerMS},
		{"cpu_ms", r.CPUMS, MaxCPU},
		{"stdout_bytes", r.StdoutBytes, MaxBytes},
		{"stderr_bytes", r.StderrBytes, MaxBytes},
		{"chunk_bytes", r.ChunkBytes, 64 * 1024},
		{"chunk_delay_ms", r.ChunkDelayMS, 100},
		{"write_bytes", r.WriteBytes, MaxBytes},
		{"tail_delay_ms", r.TailDelayMS, MaxWorkerMS},
		{"tail_bytes", r.TailBytes, MaxBytes},
		{"tail_stderr_bytes", r.TailStderrBytes, MaxBytes},
		{"child_cpu_ms", r.ChildCPUMS, MaxCPU},
		{"exit_code", r.ExitCode, 125},
	}
	for _, b := range bounds {
		if b.value < 0 || b.value > b.max {
			return fmt.Errorf("%s is outside [0, %d]", b.name, b.max)
		}
	}

	chunk := r.BlockSize()
	if r.ChunkDelayMS*((r.StdoutBytes+r.StderrBytes+2*chunk-2)/chunk) > MaxWorkerMS {
		return errors.New("chunk pacing exceeds worker time limit")
	}
	if r.WriteBytes > 0 && r.Mode != Persist {
		return errors.New("write_bytes requires persist mode")
	}
	if r.ChunkDelayMS > 0 && r.StdoutBytes+r.StderrBytes == 0 {
		return errors.New("chunk pacing requires output bytes")
	}
	return nil
}

func (r Recipe) BlockSize() int {
	if r.ChunkBytes > 0 {
		return r.ChunkBytes
	}
	return 4096
}

func (r Recipe) UsesInput() bool {
	return r.Mode == Consume || r.Mode == Relay
}

func (r Recipe) HasDescendant() bool {
	return r.TailBytes > 0 || r.TailStderrBytes > 0 || r.TailDelayMS > 0 || r.ChildCPUMS > 0
}

type invocation struct {
	Recipe Recipe `json:"recipe"`
	Role   string `json:"role"`
}

func encode(r Recipe, role string) string {
	data, _ := json.Marshal(invocation{Recipe: r, Role: role})
	return base64.RawURLEncoding.EncodeToString(data)
}

func decode(args []string) (invocation, error) {
	var inv invocation
	if len(args) != 1 || len(args[0]) > 2048 {
		return inv, errors.New("invalid worker invocation")
	}
	data, err := base64.RawURLEncoding.DecodeString(args[0])
	if err != nil {
		return inv, err
	}
	reader := json.NewDecoder(strings.NewReader(string(data)))
	reader.DisallowUnknownFields()
	if err = reader.Decode(&inv); err != nil {
		return inv, err
	}
	var trailing any
	if err = reader.Decode(&trailing); err != io.EOF {
		return inv, errors.New("unexpected data in worker invocation")
	}
	if inv.Role != "stage" && inv.Role != "tail" {
		return inv, errors.New("invalid worker role")
	}
	return inv, inv.Recipe.Validate()
}
