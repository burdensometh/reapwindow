// Package control coordinates execution, observation and the public HTTP service.
package control

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"log"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"time"

	"reapwindow/internal/settlement"
	"reapwindow/internal/stages"
	"reapwindow/internal/usage"
)

const (
	maxActive   = 64
	recentLimit = 16
	drainGrace  = 70 * time.Millisecond
	killGrace   = 140 * time.Millisecond
)

var (
	ErrBusy     = errors.New("too many active runs")
	ErrClosing  = errors.New("service is shutting down")
	ErrTerminal = errors.New("run already terminal")
)

type Config struct {
	StateDir     string
	Parallel     int
	Poll         time.Duration
	PreviewBytes int
}

func (c Config) validate() error {
	if c.StateDir == "" {
		return errors.New("state directory is required")
	}
	if c.Parallel < 1 || c.Parallel > 128 {
		return errors.New("parallel must be between 1 and 128")
	}
	if c.Poll < 5*time.Millisecond || c.Poll > 10*time.Second {
		return errors.New("poll must be between 5ms and 10s")
	}
	if c.PreviewBytes < 128 || c.PreviewBytes > 65536 {
		return errors.New("preview must be between 128 and 65536 bytes")
	}
	return nil
}

type Engine struct {
	conf       Config
	executable string
	ledger     *settlement.Ledger
	policies   *usage.Policies
	proc       usage.Proc

	mu      sync.RWMutex
	runs    map[string]*job
	recent  []string
	active  int
	closing bool
	slots   chan struct{}
	ctx     context.Context
	stop    context.CancelFunc
	wg      sync.WaitGroup
	closed  sync.Once
	started time.Time

	startedChildren  atomic.Uint64
	reapedChildren   atomic.Uint64
	manualSweeps     atomic.Uint64
	backgroundSweeps atomic.Uint64
	sampleReads      atomic.Uint64
	lastSweep        atomic.Pointer[usage.Sweep]
	recovered        int
}

func Open(conf Config) (*Engine, error) {
	if err := conf.validate(); err != nil {
		return nil, err
	}
	exe, err := os.Executable()
	if err != nil {
		return nil, err
	}
	exe, err = filepath.Abs(exe)
	if err != nil {
		return nil, err
	}
	l, err := settlement.Open(conf.StateDir)
	if err != nil {
		return nil, err
	}
	policies, recovered, err := prepare(l)
	if err != nil {
		l.Close()
		return nil, err
	}

	ctx, cancel := context.WithCancel(context.Background())
	engine := &Engine{
		conf: conf, executable: exe, ledger: l, policies: policies,
		proc: usage.LinuxProc(), runs: make(map[string]*job),
		slots: make(chan struct{}, conf.Parallel),
		ctx:   ctx, stop: cancel, started: time.Now().UTC(), recovered: recovered,
	}
	engine.wg.Add(1)
	go engine.poll()
	return engine, nil
}

func prepare(l *settlement.Ledger) (*usage.Policies, int, error) {
	raw, err := l.LoadPolicy()
	if err != nil {
		return nil, 0, err
	}
	policies, err := usage.NewPolicies(raw)
	if err != nil {
		return nil, 0, err
	}
	if len(raw) == 0 {
		if err := l.SavePolicy(policies.History()); err != nil {
			return nil, 0, err
		}
	}
	count, err := l.Recover()
	return policies, count, err
}

func (e *Engine) Close() {
	e.closed.Do(func() {
		e.mu.Lock()
		e.closing = true
		e.stop()
		e.mu.Unlock()
		e.wg.Wait()
		if err := e.ledger.Close(); err != nil {
			log.Printf("close ledger: %v", err)
		}
	})
}

func (e *Engine) Submit(spec stages.Spec) (settlement.Admission, error) {
	spec, err := stages.Normalize(spec)
	if err != nil {
		return settlement.Admission{}, validationError{err}
	}
	id, err := newID()
	if err != nil {
		return settlement.Admission{}, err
	}

	e.mu.Lock()
	defer e.mu.Unlock()
	if e.closing {
		return settlement.Admission{}, ErrClosing
	}
	if e.active >= maxActive {
		return settlement.Admission{}, ErrBusy
	}
	// Pin the policy revision that prices this whole run. Every later charge,
	// live estimate and the terminal receipt resolve through this snapshot so a
	// mid-run rate change cannot move an already admitted run.
	policy := e.policies.Current()
	a := settlement.Admission{
		Version: settlement.Version, ID: id, AcceptedAt: time.Now().UTC(),
		Spec: spec, InputHash: spec.Fingerprint(),
		PolicyAtAdmission: policy.Version,
	}
	if err := e.ledger.Admit(a); err != nil {
		return settlement.Admission{}, err
	}
	j := newJob(e, a, policy)
	e.runs[id] = j
	e.active++
	e.wg.Add(1)
	go e.execute(j)
	return a, nil
}

func newID() (string, error) {
	var id [12]byte
	if _, err := rand.Read(id[:]); err != nil {
		return "", err
	}
	return hex.EncodeToString(id[:]), nil
}

func (e *Engine) execute(j *job) {
	defer e.wg.Done()
	defer j.stop()
	j.run()

	e.mu.Lock()
	defer e.mu.Unlock()
	e.active--
	e.recent = append(e.recent, j.admission.ID)
	if len(e.recent) > recentLimit {
		old := e.recent[0]
		e.recent = e.recent[1:]
		delete(e.runs, old)
	}
}

func (e *Engine) lookup(id string) *job {
	e.mu.RLock()
	defer e.mu.RUnlock()
	return e.runs[id]
}

// policyFor resolves the revision a run was priced under. The append-only
// policy history keeps admission versions resolvable after restart; the
// fallback only covers corrupted state and never silently upgrades charges.
func (e *Engine) policyFor(version uint64) usage.Policy {
	if p, ok := e.policies.Version(version); ok {
		return p
	}
	return e.policies.Current()
}

func (e *Engine) jobs() []*job {
	e.mu.RLock()
	defer e.mu.RUnlock()
	jobs := make([]*job, 0, len(e.runs))
	for _, j := range e.runs {
		jobs = append(jobs, j)
	}
	return jobs
}

func (e *Engine) poll() {
	defer e.wg.Done()
	ticker := time.NewTicker(e.conf.Poll)
	defer ticker.Stop()
	for {
		select {
		case <-e.ctx.Done():
			return
		case <-ticker.C:
			e.sample(false)
		}
	}
}

func (e *Engine) sample(manual bool) usage.Sweep {
	var live []*usage.Observer
	for _, j := range e.jobs() {
		live = append(live, j.observers()...)
	}
	sweep := usage.SampleAll(live)
	e.lastSweep.Store(&sweep)
	e.sampleReads.Add(uint64(sweep.Observers))
	if manual {
		e.manualSweeps.Add(1)
	} else {
		e.backgroundSweeps.Add(1)
	}
	return sweep
}

func (e *Engine) Cancel(id string) (View, error) {
	j := e.lookup(id)
	if j == nil {
		if e.ledger.Has(id) {
			return View{}, ErrTerminal
		}
		return View{}, os.ErrNotExist
	}
	if err := j.requestCancel(); err != nil {
		return View{}, err
	}
	return j.view(), nil
}

type Stats struct {
	StartedAt        time.Time    `json:"started_at"`
	Active           int          `json:"active"`
	Retained         int          `json:"retained"`
	Parallel         int          `json:"parallel"`
	Recovered        int          `json:"recovered"`
	StartedChildren  uint64       `json:"started_children"`
	ReapedChildren   uint64       `json:"reaped_children"`
	ManualSweeps     uint64       `json:"manual_sweeps"`
	BackgroundSweeps uint64       `json:"background_sweeps"`
	SampleReads      uint64       `json:"sample_reads"`
	LastSweep        *usage.Sweep `json:"last_sweep,omitempty"`
}

func (e *Engine) stats() Stats {
	e.mu.RLock()
	defer e.mu.RUnlock()
	return Stats{
		StartedAt: e.started, Active: e.active, Retained: len(e.recent),
		Parallel: e.conf.Parallel, Recovered: e.recovered,
		StartedChildren: e.startedChildren.Load(), ReapedChildren: e.reapedChildren.Load(),
		ManualSweeps: e.manualSweeps.Load(), BackgroundSweeps: e.backgroundSweeps.Load(),
		SampleReads: e.sampleReads.Load(), LastSweep: e.lastSweep.Load(),
	}
}

type validationError struct{ error }

func invalid(format string, args ...any) error {
	return validationError{fmt.Errorf(format, args...)}
}
