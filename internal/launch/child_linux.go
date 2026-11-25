package launch

import (
	"bytes"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"syscall"
	"time"
)

type Exit struct {
	At                  time.Time `json:"at"`
	Code                int       `json:"code"`
	Signal              string    `json:"signal,omitempty"`
	UserNS              int64     `json:"user_ns"`
	SystemNS            int64     `json:"system_ns"`
	MaxRSSKiB           int64     `json:"max_rss_kib"`
	BlockIn             int64     `json:"block_in"`
	BlockOut            int64     `json:"block_out"`
	MajorFaults         int64     `json:"major_faults"`
	MinorFaults         int64     `json:"minor_faults"`
	VoluntarySwitches   int64     `json:"voluntary_switches"`
	InvoluntarySwitches int64     `json:"involuntary_switches"`
	WaitError           string    `json:"wait_error,omitempty"`
}

type Streams struct {
	Stdout *os.File
	Stderr *os.File
}

func (s Streams) Close() {
	s.Stdout.Close()
	s.Stderr.Close()
}

type Child struct {
	cmd     *exec.Cmd
	PID     int
	Started time.Time
	Streams Streams
}

// Start does not use the exec-managed StdoutPipe. The read halves belong to
// the collector and remain valid after Wait has reaped the direct process.
func Start(executable, dir string, recipe Recipe, input []byte) (*Child, error) {
	if err := recipe.Validate(); err != nil {
		return nil, err
	}
	if len(input) > MaxBytes {
		return nil, errors.New("input exceeds worker limit")
	}
	out, outWrite, err := os.Pipe()
	if err != nil {
		return nil, err
	}
	defer outWrite.Close()

	stderr, errWrite, err := os.Pipe()
	if err != nil {
		out.Close()
		return nil, err
	}
	defer errWrite.Close()

	cmd := exec.Command(executable, "worker", encode(recipe, "stage"))
	cmd.Dir = dir
	cmd.Env = []string{"LANG=C", "TZ=UTC", "GOMAXPROCS=1"}
	cmd.Stdout = outWrite
	cmd.Stderr = errWrite
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}

	if len(input) > 0 {
		cmd.Stdin = bytes.NewReader(input)
	}

	at := time.Now().UTC()
	if err := cmd.Start(); err != nil {
		out.Close()
		stderr.Close()
		return nil, fmt.Errorf("start synthetic worker: %w", err)
	}
	return &Child{
		cmd:     cmd,
		Started: at,
		PID:     cmd.Process.Pid,
		Streams: Streams{Stdout: out, Stderr: stderr},
	}, nil
}

func (c *Child) SignalGroup(sig syscall.Signal) error {
	err := syscall.Kill(-c.PID, sig)
	if errors.Is(err, syscall.ESRCH) {
		return nil
	}
	return err
}

// Wait belongs to a single caller. A nonzero process status is business
// evidence; an error with no ProcessState means the wait itself failed.
func (c *Child) Wait() Exit {
	err := c.cmd.Wait()
	result := Exit{At: time.Now().UTC(), Code: -1}
	state := c.cmd.ProcessState
	if state == nil {
		if err != nil {
			result.WaitError = err.Error()
		}
		return result
	}

	result.Code = state.ExitCode()
	result.UserNS = state.UserTime().Nanoseconds()
	result.SystemNS = state.SystemTime().Nanoseconds()
	if status, ok := state.Sys().(syscall.WaitStatus); ok && status.Signaled() {
		result.Signal = status.Signal().String()
	}
	if u, ok := state.SysUsage().(*syscall.Rusage); ok {
		result.MaxRSSKiB = u.Maxrss
		result.BlockIn = u.Inblock
		result.BlockOut = u.Oublock
		result.MajorFaults = u.Majflt
		result.MinorFaults = u.Minflt
		result.VoluntarySwitches = u.Nvcsw
		result.InvoluntarySwitches = u.Nivcsw
	}
	var exitErr *exec.ExitError
	if err != nil && !errors.As(err, &exitErr) {
		result.WaitError = err.Error()
	}
	return result
}
