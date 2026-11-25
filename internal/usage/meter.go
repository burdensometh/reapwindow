package usage

import (
	"sync"
	"time"

	"reapwindow/internal/launch"
)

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
	IOOrigin    string   `json:"io_origin"`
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
		sample: Reading{Identity: Identity{PID: pid}, CPUOrigin: "unavailable", IOOrigin: "unavailable"},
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
	o.sample.MaxRSSBytes = max(o.sample.MaxRSSBytes, next.RSSBytes)
	if next.IO != nil {
		o.sample.ReadBytes = next.IO.ReadBytes
		o.sample.WriteBytes = next.IO.WriteBytes
		o.sample.IOOrigin = "proc"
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
		o.sample.MaxRSSBytes = max(o.sample.MaxRSSBytes, uint64(max(exit.MaxRSSKiB, 0))*1024)
		o.sample.BlockIn = exit.BlockIn
		o.sample.BlockOut = exit.BlockOut
	}
	return clone(o.sample)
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
