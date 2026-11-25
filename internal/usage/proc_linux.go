// Package usage samples visible Linux process identities and prices observations.
package usage

import (
	"encoding/binary"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"
)

type Identity struct {
	PID        int    `json:"pid"`
	StartTicks uint64 `json:"start_ticks"`
	Parent     int    `json:"ppid"`
	Group      int    `json:"group"`
	Comm       string `json:"comm"`
}

type IO struct {
	CharactersRead    uint64 `json:"rchar"`
	CharactersWritten uint64 `json:"wchar"`
	ReadCalls         uint64 `json:"syscr"`
	WriteCalls        uint64 `json:"syscw"`
	ReadBytes         uint64 `json:"read_bytes"`
	WriteBytes        uint64 `json:"write_bytes"`
	CanceledWrites    uint64 `json:"cancelled_write_bytes"`
}

type Sample struct {
	Identity    Identity  `json:"identity"`
	At          time.Time `json:"at"`
	State       string    `json:"state"`
	UserNS      uint64    `json:"user_ns"`
	SystemNS    uint64    `json:"system_ns"`
	RSSBytes    uint64    `json:"rss_bytes"`
	MinorFaults uint64    `json:"minor_faults"`
	MajorFaults uint64    `json:"major_faults"`
	IO          *IO       `json:"io,omitempty"`
	IOError     string    `json:"io_error,omitempty"`
}

type Proc struct {
	root  string
	hertz uint64
	page  uint64
}

func LinuxProc() Proc {
	hertz := getClockTicks("/proc/self/auxv")
	if hertz == 0 {
		hertz = 100
	}
	return Proc{root: "/proc", hertz: hertz, page: uint64(os.Getpagesize())}
}

func getClockTicks(path string) uint64 {
	b, err := os.ReadFile(path)
	if err != nil {
		return 0
	}
	n := strconv.IntSize / 8
	for len(b) >= n*2 {
		if n == 8 {
			if binary.NativeEndian.Uint64(b) == 17 {
				return binary.NativeEndian.Uint64(b[n:])
			}
		} else if binary.NativeEndian.Uint32(b) == 17 {
			return uint64(binary.NativeEndian.Uint32(b[n:]))
		}
		b = b[n*2:]
	}
	return 0
}

func (p Proc) Sample(pid int) (Sample, error) {
	dir := filepath.Join(p.root, strconv.Itoa(pid))
	before, err := p.stat(dir)
	if err != nil {
		return Sample{}, err
	}
	counters, ioErr := readIO(filepath.Join(dir, "io"))
	after, err := p.stat(dir)
	if err != nil {
		return Sample{}, err
	}
	if before.Identity.StartTicks != after.Identity.StartTicks || before.Identity.PID != after.Identity.PID {
		return Sample{}, errors.New("pid identity changed during read")
	}
	after.At = time.Now().UTC()
	if ioErr != nil {
		after.IOError = ioErr.Error()
	} else {
		after.IO = &counters
	}
	return after, nil
}

func (p Proc) stat(dir string) (Sample, error) {
	b, err := os.ReadFile(filepath.Join(dir, "stat"))
	if err != nil {
		return Sample{}, err
	}
	return parseStat(string(b), p.hertz, p.page)
}

func parseStat(stat string, hertz, page uint64) (Sample, error) {
	open := strings.IndexByte(stat, '(')
	close := strings.LastIndexByte(stat, ')')
	if open < 1 || close <= open {
		return Sample{}, errors.New("missing proc stat comm")
	}
	pid, err := strconv.Atoi(strings.TrimSpace(stat[:open]))
	if err != nil {
		return Sample{}, err
	}
	fields := strings.Fields(stat[close+1:])
	if len(fields) < 22 || hertz == 0 {
		return Sample{}, errors.New("short proc stat")
	}
	parent, err := strconv.Atoi(fields[1])
	if err != nil {
		return Sample{}, err
	}
	group, err := strconv.Atoi(fields[2])
	if err != nil {
		return Sample{}, err
	}
	s := Sample{
		Identity: Identity{PID: pid, StartTicks: 0, Parent: parent, Group: group, Comm: stat[open+1 : close]},
		State:    fields[0],
	}
	for _, item := range []struct {
		index int
		dst   *uint64
	}{
		{7, &s.MinorFaults}, {9, &s.MajorFaults}, {11, &s.UserNS}, {12, &s.SystemNS}, {19, &s.Identity.StartTicks},
	} {
		*item.dst, err = strconv.ParseUint(fields[item.index], 10, 64)
		if err != nil {
			return Sample{}, err
		}
	}
	s.UserNS = ticksToNS(s.UserNS, hertz)
	s.SystemNS = ticksToNS(s.SystemNS, hertz)
	rss, err := strconv.ParseInt(fields[21], 10, 64)
	if err != nil {
		return Sample{}, err
	}
	if rss > 0 {
		s.RSSBytes = uint64(rss) * page
	}
	return s, nil
}

func ticksToNS(ticks, hertz uint64) uint64 {
	second := uint64(time.Second)
	return ticks/hertz*second + ticks%hertz*second/hertz
}

func readIO(path string) (IO, error) {
	b, err := os.ReadFile(path)
	if err != nil {
		return IO{}, err
	}
	return parseIO(string(b))
}

func parseIO(raw string) (IO, error) {
	result := IO{}
	destinations := map[string]*uint64{
		"rchar": &result.CharactersRead, "wchar": &result.CharactersWritten,
		"syscr": &result.ReadCalls, "syscw": &result.WriteCalls,
		"read_bytes": &result.ReadBytes, "write_bytes": &result.WriteBytes,
		"cancelled_write_bytes": &result.CanceledWrites,
	}
	for _, line := range strings.Split(raw, "\n") {
		key, value, has := strings.Cut(line, ":")
		if !has {
			continue
		}
		if dst, found := destinations[key]; found {
			v, err := strconv.ParseUint(strings.TrimSpace(value), 10, 64)
			if err != nil {
				return IO{}, fmt.Errorf("proc io %s: %w", key, err)
			}
			*dst = v
			delete(destinations, key)
		}
	}
	if len(destinations) > 0 {
		return IO{}, errors.New("short proc io")
	}
	return result, nil
}
