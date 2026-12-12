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
	CPUBasis      Basis  `json:"cpu_basis,omitempty"`
	ReadBasis     Basis  `json:"read_basis,omitempty"`
	WriteBasis    Basis  `json:"write_basis,omitempty"`
	// Complete is false when any component could not be priced. Units for the
	// computable components are still present and can be audited on their own,
	// but Total is not a settled charge.
	Complete bool `json:"complete"`
	// Unpriced names the components whose evidence is unknown.
	Unpriced []string `json:"unpriced,omitempty"`
}

// Evidence returns the basis of each charge component, falling back to the
// observation that produced the reading when a record predates basis fields.
func (c Charge) Evidence(r Reading) (cpu, read, write Basis) {
	cpu, read, write = r.Evidence()
	if c.CPUBasis != "" {
		cpu = c.CPUBasis
	}
	if c.ReadBasis != "" {
		read = c.ReadBasis
	}
	if c.WriteBasis != "" {
		write = c.WriteBasis
	}
	return cpu, read, write
}

func (p Policy) Price(r Reading) Charge {
	cpuBasis, readBasis, writeBasis := r.Evidence()
	charge := Charge{
		PolicyVersion: p.Version,
		CPUBasis:      cpuBasis, ReadBasis: readBasis, WriteBasis: writeBasis,
	}
	if cpuBasis.Known() {
		charge.CPUUnits = scale(sum(r.UserNS, r.SystemNS), p.Rates.CPUMilliPerMS, uint64(time.Millisecond))
	} else {
		charge.Unpriced = append(charge.Unpriced, "cpu")
	}
	if readBasis.Known() {
		charge.ReadUnits = scale(r.ReadBytes, p.Rates.ReadMilliPerKiB, 1024)
	} else {
		charge.Unpriced = append(charge.Unpriced, "read")
	}
	if writeBasis.Known() {
		charge.WriteUnits = scale(r.WriteBytes, p.Rates.WriteMilliPerKiB, 1024)
	} else {
		charge.Unpriced = append(charge.Unpriced, "write")
	}
	charge.Complete = len(charge.Unpriced) == 0
	charge.Total = Sum(charge.CPUUnits, charge.ReadUnits, charge.WriteUnits)
	return charge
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

// Sum adds component units with saturating overflow handling.
func Sum(values ...uint64) uint64 {
	var total uint64
	for _, v := range values {
		total = sum(total, v)
	}
	return total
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
	// Complete is true only when every reading's charge could be priced.
	Complete bool `json:"complete"`
	// Unpriced counts charge components whose evidence was unknown.
	Unpriced uint64 `json:"unpriced_components"`
	// UnknownIO counts readings whose read or write bytes were never observed.
	UnknownIO uint64 `json:"unknown_io_readings"`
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
	_, readBasis, writeBasis := c.Evidence(r)
	if !readBasis.Known() || !writeBasis.Known() {
		t.UnknownIO++
	}
	if n := len(c.Unpriced); n > 0 {
		t.Unpriced = sum(t.Unpriced, uint64(n))
	}
	t.Complete = t.Unpriced == 0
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
	t.Unpriced = sum(t.Unpriced, b.Unpriced)
	t.UnknownIO = sum(t.UnknownIO, b.UnknownIO)
	t.Complete = t.Unpriced == 0
}
