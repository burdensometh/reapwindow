package usage

import (
	"sync"
	"time"

	"reapwindow/internal/launch"
)

// Basis records the evidence behind a counter. Observed bytes were read from a
// live proc sample, Zero is a counter proven to be zero, and Unknown means the
// counter was never observed and cannot be reported as zero.
type Basis string

const (
	BasisObserved Basis = "observed"
	BasisZero     Basis = "zero"
	BasisUnknown  Basis = "unknown"
)

// Known reports whether the basis licenses a numeric answer (observed or zero).
func (b Basis) Known() bool {
	return b == BasisObserved || b == BasisZero
}

func observationBasis(value uint64) Basis {
	if value > 0 {
		return BasisObserved
	}
	return BasisZero
}

// basisFromOrigin fills a basis for records written before bases were stored.
func basisFromOrigin(origin string, value uint64) Basis {
	switch origin {
	case "", "unavailable":
		return BasisUnknown
	default:
		// A recorded origin means the value was sampled (proc) or taken from
		// wait; either way a nonzero value is observed and a zero is proven.
		return observationBasis(value)
	}
}

type Reading struct {
	Identity    Identity `json:"identity"`
	Last        *Sample  `json:"last,omitempty"`
	Attempts    uint64   `json:"attempts"`
	Successful  uint64   `json:"successful"`
	LastError   string   `json:"last_error,omitempty"`
	UserNS      uint64   `json:"user_ns"`
	SystemNS    uint64   `json:"system_ns"`
	MaxRSSBytes uint64   `json:"max_rss_bytes"`
	ReadBytes   uint64   `json:"read_bytes"`
	WriteBytes  uint64   `json:"write_bytes"`
	CPUOrigin   string   `json:"cpu_origin"`
	CPUBasis    Basis    `json:"cpu_basis"`
	IOOrigin    string   `json:"io_origin"`
	ReadBasis   Basis    `json:"read_basis"`
	WriteBasis  Basis    `json:"write_basis"`
	Final       bool     `json:"final"`
	BlockIn     int64    `json:"block_in"`
	BlockOut    int64    `json:"block_out"`
}

type Observer struct {
	proc   Proc
	mu     sync.Mutex
	pid    int
	sample Reading
}

func NewObserver(proc Proc, pid int) *Observer {
	return &Observer{
		proc:   proc,
		pid:    pid,
		sample: Reading{Identity: Identity{PID: pid}, CPUOrigin: "unavailable", CPUBasis: BasisUnknown, IOOrigin: "unavailable", ReadBasis: BasisUnknown, WriteBasis: BasisUnknown},
	}
}

func (o *Observer) Record() Reading {
	o.mu.Lock()
	defer o.mu.Unlock()

	if o.sample.Final {
		return clone(o.sample)
	}
	o.sample.Attempts++
	next, err := o.proc.Sample(o.pid)
	if err != nil {
		o.sample.LastError = err.Error()
		return clone(o.sample)
	}
	if o.sample.Successful > 0 && next.Identity.StartTicks != o.sample.Identity.StartTicks {
		o.sample.LastError = "sample does not belong to original process"
		return clone(o.sample)
	}
	o.sample.Identity = next.Identity
	o.sample.Successful++
	o.sample.LastError = ""
	o.sample.Last = &next
	o.sample.UserNS = next.UserNS
	o.sample.SystemNS = next.SystemNS
	o.sample.CPUOrigin = "proc"
	o.sample.CPUBasis = observationBasis(next.UserNS + next.SystemNS)
	o.sample.MaxRSSBytes = max(o.sample.MaxRSSBytes, next.RSSBytes)
	if next.IO != nil {
		o.sample.ReadBytes = next.IO.ReadBytes
		o.sample.WriteBytes = next.IO.WriteBytes
		o.sample.IOOrigin = "proc"
		o.sample.ReadBasis = observationBasis(next.IO.ReadBytes)
		o.sample.WriteBasis = observationBasis(next.IO.WriteBytes)
	}
	return clone(o.sample)
}

func (o *Observer) Read() Reading {
	o.mu.Lock()
	defer o.mu.Unlock()
	return clone(o.sample)
}

func (o *Observer) Close(exit launch.Exit) Reading {
	o.mu.Lock()
	defer o.mu.Unlock()
	if o.sample.Final {
		return clone(o.sample)
	}
	o.sample.Final = true
	if exit.WaitError == "" {
		o.sample.UserNS = uint64(max(exit.UserNS, 0))
		o.sample.SystemNS = uint64(max(exit.SystemNS, 0))
		o.sample.CPUOrigin = "wait"
		o.sample.CPUBasis = observationBasis(o.sample.UserNS + o.sample.SystemNS)
		o.sample.MaxRSSBytes = max(o.sample.MaxRSSBytes, uint64(max(exit.MaxRSSKiB, 0))*1024)
		o.sample.BlockIn = exit.BlockIn
		o.sample.BlockOut = exit.BlockOut
	}
	// Byte counters come only from proc io. Exit rusage reports block counts,
	// which are different units, so an unsampled stage keeps unknown bytes even
	// when the kernel recorded writes. Later samples cannot revise this: Final
	// short-circuits both Record and Close.
	o.sample.CPUBasis = settledBasis(o.sample.CPUBasis, o.sample.CPUOrigin, o.sample.UserNS+o.sample.SystemNS)
	o.sample.ReadBasis = settledBasis(o.sample.ReadBasis, o.sample.IOOrigin, o.sample.ReadBytes)
	o.sample.WriteBasis = settledBasis(o.sample.WriteBasis, o.sample.IOOrigin, o.sample.WriteBytes)
	// A proc sample can show zero bytes that the kernel only accounted to the
	// process after the read (dirty pages flushed on exit). Exit block counts are
	// the evidence that a zero byte reading was not final, so the byte basis
	// becomes unknown rather than a settled zero.
	if o.sample.ReadBasis == BasisZero && exit.BlockIn > 0 {
		o.sample.ReadBasis = BasisUnknown
	}
	if o.sample.WriteBasis == BasisZero && exit.BlockOut > 0 {
		o.sample.WriteBasis = BasisUnknown
	}
	return clone(o.sample)
}

func settledBasis(current Basis, origin string, value uint64) Basis {
	if current != "" {
		return current
	}
	return basisFromOrigin(origin, value)
}

// Evidence reports the basis of each priced component. A stored basis wins;
// records written before bases existed are classified from their origin. A
// stage with no process identity never consumed anything, which is proven
// zero rather than unknown.
func (r Reading) Evidence() (cpu, read, write Basis) {
	if r.Identity.PID == 0 {
		return BasisZero, BasisZero, BasisZero
	}
	cpu = settledBasis(r.CPUBasis, r.CPUOrigin, r.UserNS+r.SystemNS)
	read = settledBasis(r.ReadBasis, r.IOOrigin, r.ReadBytes)
	write = settledBasis(r.WriteBasis, r.IOOrigin, r.WriteBytes)
	return cpu, read, write
}

func clone(r Reading) Reading {
	if r.Last == nil {
		return r
	}
	latest := *r.Last
	if latest.IO != nil {
		counters := *latest.IO
		latest.IO = &counters
	}
	r.Last = &latest
	return r
}

type Sweep struct {
	At        time.Time `json:"at"`
	Observers int       `json:"observers"`
	ElapsedNS int64     `json:"elapsed_ns"`
}

func SampleAll(observers []*Observer) Sweep {
	begin := time.Now()
	for _, o := range observers {
		o.Record()
	}
	return Sweep{At: begin.UTC(), Observers: len(observers), ElapsedNS: time.Since(begin).Nanoseconds()}
}
