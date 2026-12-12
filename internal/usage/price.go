package usage

import (
	"errors"
	"fmt"
	"math"
	"sync"
	"time"
)

const MaxRate = 10000

type Rates struct {
	CPUMilliPerMS    uint64 `json:"cpu_units_per_ms"`
	ReadMilliPerKiB  uint64 `json:"read_units_per_kib"`
	WriteMilliPerKiB uint64 `json:"write_units_per_kib"`
}

func (r Rates) Validate() error {
	if r.CPUMilliPerMS > MaxRate || r.ReadMilliPerKiB > MaxRate || r.WriteMilliPerKiB > MaxRate {
		return fmt.Errorf("individual rates cannot exceed %d", MaxRate)
	}
	return nil
}

type Policy struct {
	Version     uint64    `json:"version"`
	EffectiveAt time.Time `json:"effective_at"`
	Rates       Rates     `json:"rates"`
}

type Policies struct {
	mu    sync.RWMutex
	items []Policy
}

func NewPolicies(history []Policy) (*Policies, error) {
	if len(history) == 0 {
		history = []Policy{{
			Version: 1, EffectiveAt: time.Now().UTC(),
			Rates: Rates{CPUMilliPerMS: 2, ReadMilliPerKiB: 1, WriteMilliPerKiB: 3},
		}}
	}
	for i, policy := range history {
		if policy.Version != uint64(i)+1 || policy.EffectiveAt.IsZero() {
			return nil, errors.New("invalid policy history")
		}
		if err := policy.Rates.Validate(); err != nil {
			return nil, err
		}
	}
	return &Policies{items: append([]Policy(nil), history...)}, nil
}

func (p *Policies) Current() Policy {
	p.mu.RLock()
	defer p.mu.RUnlock()
	return p.items[len(p.items)-1]
}

// Version resolves an immutable policy revision by its version number. Policy
// history is append-only, so a version pinned at admission stays resolvable for
// the lifetime of the ledger, including after a service restart.
func (p *Policies) Version(version uint64) (Policy, bool) {
	p.mu.RLock()
	defer p.mu.RUnlock()
	if version < 1 || version > uint64(len(p.items)) {
		return Policy{}, false
	}
	return p.items[version-1], true
}

func (p *Policies) History() []Policy {
	p.mu.RLock()
	defer p.mu.RUnlock()
	return append([]Policy(nil), p.items...)
}

func (p *Policies) Change(r Rates, save func([]Policy) error) (Policy, error) {
	if err := r.Validate(); err != nil {
		return Policy{}, err
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	current := p.items[len(p.items)-1]
	if r == current.Rates {
		return current, nil
	}
	version := Policy{Version: current.Version + 1, EffectiveAt: time.Now().UTC(), Rates: r}
	updated := append(append([]Policy(nil), p.items...), version)
	if err := save(updated); err != nil {
		return Policy{}, err
	}
	p.items = updated
	return version, nil
}

type Charge struct {
	PolicyVersion uint64 `json:"policy_version"`
	CPUUnits      uint64 `json:"cpu_units"`
	ReadUnits     uint64 `json:"read_units"`
	WriteUnits    uint64 `json:"write_units"`
	Total         uint64 `json:"total_units"`
}

func (p Policy) Price(r Reading) Charge {
	cpu := scale(sum(r.UserNS, r.SystemNS), p.Rates.CPUMilliPerMS, uint64(time.Millisecond))
	read := scale(r.ReadBytes, p.Rates.ReadMilliPerKiB, 1024)
	write := scale(r.WriteBytes, p.Rates.WriteMilliPerKiB, 1024)
	return Charge{
		PolicyVersion: p.Version,
		CPUUnits:      cpu, ReadUnits: read, WriteUnits: write,
		Total: sum(sum(cpu, read), write),
	}
}

func scale(n, rate, unit uint64) uint64 {
	q, r := n/unit, n%unit
	if rate > 0 && q > math.MaxUint64/rate {
		return math.MaxUint64
	}
	return sum(q*rate, r*rate/unit)
}

func sum(a, b uint64) uint64 {
	if a > math.MaxUint64-b {
		return math.MaxUint64
	}
	return a + b
}

type Totals struct {
	UserNS        uint64 `json:"user_ns"`
	SystemNS      uint64 `json:"system_ns"`
	ReadBytes     uint64 `json:"read_bytes"`
	WriteBytes    uint64 `json:"write_bytes"`
	MaxRSSBytes   uint64 `json:"max_rss_bytes"`
	ChargedUnits  uint64 `json:"charged_units"`
	WithCPU       uint64 `json:"with_cpu"`
	WithIO        uint64 `json:"with_io"`
	FinalReadings uint64 `json:"final_readings"`
}

func (t *Totals) Apply(r Reading, c Charge) {
	t.UserNS = sum(t.UserNS, r.UserNS)
	t.SystemNS = sum(t.SystemNS, r.SystemNS)
	t.ReadBytes = sum(t.ReadBytes, r.ReadBytes)
	t.WriteBytes = sum(t.WriteBytes, r.WriteBytes)
	t.MaxRSSBytes = max(t.MaxRSSBytes, r.MaxRSSBytes)
	t.ChargedUnits = sum(t.ChargedUnits, c.Total)
	if r.CPUOrigin != "" && r.CPUOrigin != "unavailable" {
		t.WithCPU++
	}
	if r.IOOrigin != "" && r.IOOrigin != "unavailable" {
		t.WithIO++
	}
	if r.Final {
		t.FinalReadings++
	}
}

func (t *Totals) Merge(b Totals) {
	t.UserNS = sum(t.UserNS, b.UserNS)
	t.SystemNS = sum(t.SystemNS, b.SystemNS)
	t.ReadBytes = sum(t.ReadBytes, b.ReadBytes)
	t.WriteBytes = sum(t.WriteBytes, b.WriteBytes)
	t.MaxRSSBytes = max(t.MaxRSSBytes, b.MaxRSSBytes)
	t.ChargedUnits = sum(t.ChargedUnits, b.ChargedUnits)
	t.WithCPU = sum(t.WithCPU, b.WithCPU)
	t.WithIO = sum(t.WithIO, b.WithIO)
	t.FinalReadings = sum(t.FinalReadings, b.FinalReadings)
}
