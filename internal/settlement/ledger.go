package settlement

import (
	"cmp"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"time"

	"reapwindow/internal/usage"
)

type Ledger struct {
	root  string
	lock  *os.File
	mu    sync.RWMutex
	order []Header
	index map[string]Header
}

func Open(root string) (*Ledger, error) {
	root, err := filepath.Abs(root)
	if err != nil {
		return nil, err
	}
	if err := os.MkdirAll(root, 0700); err != nil {
		return nil, err
	}
	lock, err := openLock(root)
	if err != nil {
		return nil, err
	}
	l := &Ledger{root: root, lock: lock, index: make(map[string]Header)}
	if err := l.initialize(); err != nil {
		l.Close()
		return nil, err
	}
	return l, nil
}

func (l *Ledger) initialize() error {
	for _, sub := range []string{"admitted", "progress", "history", "streams", "work", "policy"} {
		if err := os.MkdirAll(filepath.Join(l.root, sub), 0700); err != nil {
			return err
		}
	}
	if err := syncDirectory(l.root); err != nil {
		return err
	}
	ids, err := scanDir(filepath.Join(l.root, "history"))
	if err != nil {
		return err
	}
	for _, id := range ids {
		r, err := l.Read(id)
		if err != nil {
			return err
		}
		h := r.Header()
		l.index[h.ID] = h
		l.order = append(l.order, h)
	}
	slices.SortFunc(l.order, byFinish)
	return nil
}

func byFinish(a, b Header) int {
	if rank := b.FinishedAt.Compare(a.FinishedAt); rank != 0 {
		return rank
	}
	return cmp.Compare(b.ID, a.ID)
}

func (l *Ledger) Close() error {
	return l.lock.Close()
}

func (l *Ledger) admissionPath(id string) string {
	return filepath.Join(l.root, "admitted", id+".json")
}

func (l *Ledger) progressPath(id string) string {
	return filepath.Join(l.root, "progress", id+".json")
}

func (l *Ledger) historyPath(id string) string {
	return filepath.Join(l.root, "history", id+".json")
}

func (l *Ledger) policyPath() string {
	return filepath.Join(l.root, "policy", "rates.json")
}

func (l *Ledger) Admit(a Admission) error {
	if err := a.Validate(); err != nil {
		return err
	}
	return writeJSON(l.admissionPath(a.ID), a)
}

func (l *Ledger) OpenAdmissions() ([]Admission, error) {
	ids, err := scanDir(filepath.Join(l.root, "admitted"))
	if err != nil {
		return nil, err
	}
	result := make([]Admission, 0, len(ids))
	for _, id := range ids {
		if l.Has(id) {
			if err := l.ClearAdmission(id); err != nil {
				return nil, err
			}
			continue
		}
		a, err := readJSON[Admission](l.admissionPath(id))
		if err != nil {
			return nil, err
		}
		if a.ID != id {
			return nil, fmt.Errorf("admission file does not belong to %s", id)
		}
		if err := a.Validate(); err != nil {
			return nil, err
		}
		result = append(result, a)
	}
	return result, nil
}

func (l *Ledger) SaveProgress(p Checkpoint) error {
	if !ValidID(p.ID) || p.Version != Version || p.At.IsZero() {
		return errors.New("invalid checkpoint")
	}
	return writeJSON(l.progressPath(p.ID), p)
}

func (l *Ledger) LoadProgress(id string) (Checkpoint, error) {
	if !ValidID(id) {
		return Checkpoint{}, os.ErrNotExist
	}
	p, err := readJSON[Checkpoint](l.progressPath(id))
	if err != nil {
		return Checkpoint{}, err
	}
	if p.ID != id || p.Version != Version || p.At.IsZero() {
		return Checkpoint{}, errors.New("invalid checkpoint")
	}
	return p, nil
}

func (l *Ledger) ClearAdmission(id string) error {
	if !ValidID(id) {
		return os.ErrNotExist
	}
	if err := removeRecord(l.admissionPath(id)); err != nil {
		return err
	}
	return removeRecord(l.progressPath(id))
}

func (l *Ledger) Publish(r Receipt) error {
	if err := r.Validate(); err != nil {
		return err
	}
	l.mu.Lock()
	defer l.mu.Unlock()

	h := r.Header()
	if prior, exists := l.index[h.ID]; exists {
		if prior.FinishedAt.Equal(h.FinishedAt) && prior.Status == h.Status {
			return nil
		}
		return fmt.Errorf("receipt %s already exists", h.ID)
	}
	if err := writeJSON(l.historyPath(h.ID), r); err != nil {
		return err
	}
	i, _ := slices.BinarySearchFunc(l.order, h, byFinish)
	l.order = slices.Insert(l.order, i, h)
	l.index[h.ID] = h
	return nil
}

func (l *Ledger) Has(id string) bool {
	l.mu.RLock()
	defer l.mu.RUnlock()
	_, ok := l.index[id]
	return ok
}

func (l *Ledger) Read(id string) (Receipt, error) {
	if !ValidID(id) {
		return Receipt{}, os.ErrNotExist
	}
	r, err := readJSON[Receipt](l.historyPath(id))
	if err != nil {
		return Receipt{}, err
	}
	if r.Admission.ID != id {
		return Receipt{}, errors.New("receipt file id differs from record id")
	}
	return r, r.Validate()
}

type Page struct {
	Items      []Header `json:"items"`
	Offset     int      `json:"offset"`
	NextOffset *int     `json:"next_offset,omitempty"`
	Total      int      `json:"total"`
}

func (l *Ledger) List(filter Filter, offset, limit int) Page {
	l.mu.RLock()
	defer l.mu.RUnlock()
	p := Page{Items: make([]Header, 0, limit), Offset: offset}
	for _, h := range l.order {
		if !filter.Match(h) {
			continue
		}
		if p.Total >= offset && len(p.Items) < limit {
			p.Items = append(p.Items, h)
		}
		p.Total++
	}
	if next := offset + len(p.Items); len(p.Items) != 0 && next < p.Total {
		p.NextOffset = &next
	}
	return p
}

type Summary struct {
	Runs       int          `json:"runs"`
	Stages     int          `json:"stages"`
	Successful int          `json:"successful"`
	Totals     usage.Totals `json:"totals"`
}

func (s *Summary) Apply(h Header) {
	s.Runs++
	s.Stages += h.Stages
	if h.Status == "succeeded" {
		s.Successful++
	}
	s.Totals.Merge(h.Totals)
}

func (l *Ledger) Summarize(filter Filter) Summary {
	l.mu.RLock()
	defer l.mu.RUnlock()
	var result Summary
	for _, h := range l.order {
		if filter.Match(h) {
			result.Apply(h)
		}
	}
	return result
}

func (l *Ledger) LoadPolicy() ([]usage.Policy, error) {
	p, err := readJSON[[]usage.Policy](l.policyPath())
	if errors.Is(err, os.ErrNotExist) {
		return nil, nil
	}
	return p, err
}

func (l *Ledger) SavePolicy(p []usage.Policy) error {
	return writeJSON(l.policyPath(), p)
}

// Recover closes the runs a previous service lifetime left open. Each run
// is settled from its durable checkpoint and workspace traces only; admitted
// work is never executed again. Runs that already have a terminal receipt
// are skipped by OpenAdmissions, so repeating recovery changes nothing and
// leaves a single closing record per run.
func (l *Ledger) Recover() (int, error) {
	open, err := l.OpenAdmissions()
	if err != nil {
		return 0, err
	}
	for i, a := range open {
		// A missing or unreadable checkpoint only means there is no
		// usable evidence; the run is still closed conservatively.
		var progress *Checkpoint
		if p, err := l.LoadProgress(a.ID); err == nil {
			progress = &p
		}
		started, err := l.StartedStages(a.ID)
		if err != nil {
			return i, err
		}
		if err := l.Publish(Recovered(a, progress, started, time.Now().UTC())); err != nil {
			return i, err
		}
		if err := l.ClearAdmission(a.ID); err != nil {
			return i, err
		}
		// Scratch workspaces have no consumers once the run is closed.
		_ = l.ReleaseWork(a.ID)
	}
	return len(open), nil
}
