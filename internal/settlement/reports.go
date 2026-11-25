package settlement

import (
	"cmp"
	"fmt"
	"slices"
	"strconv"
	"time"

	"reapwindow/internal/stages"
)

type Dimension string

const (
	ByName   Dimension = "name"
	ByDay    Dimension = "day"
	ByStatus Dimension = "status"
	ByPolicy Dimension = "policy"
	ByLabel  Dimension = "label"
)

type RollupSpec struct {
	Dimension Dimension
	Label     string
}

func (s RollupSpec) Validate() error {
	switch s.Dimension {
	case ByLabel:
		if !stages.ValidKey(s.Label) {
			return fmt.Errorf("label dimension requires a label key")
		}
	case ByName, ByDay, ByStatus, ByPolicy:
		if s.Label != "" {
			return fmt.Errorf("label key only applies to label dimension")
		}
	default:
		return fmt.Errorf("invalid rollup dimension")
	}
	return nil
}

type Rollup struct {
	Dimension  Dimension   `json:"dimension"`
	Total      Summary     `json:"total"`
	Rows       []RollupRow `json:"rows"`
	Unassigned Summary     `json:"unassigned"`
}

type RollupRow struct {
	Key     string  `json:"key"`
	Summary Summary `json:"summary"`
}

func (s RollupSpec) key(h Header) (string, bool) {
	switch s.Dimension {
	case ByName:
		return h.Name, true
	case ByDay:
		return h.FinishedAt.UTC().Format(time.DateOnly), true
	case ByStatus:
		return string(h.Status), true
	case ByPolicy:
		return strconv.FormatUint(h.PolicyVersion, 10), true
	case ByLabel:
		v, ok := h.Labels[s.Label]
		return v, ok
	default:
		return "", false
	}
}

func (l *Ledger) Rollup(filter Filter, spec RollupSpec) Rollup {
	l.mu.RLock()
	defer l.mu.RUnlock()

	report := Rollup{Dimension: spec.Dimension, Rows: make([]RollupRow, 0)}
	current := make(map[string]Summary)
	for _, h := range l.order {
		if !filter.Match(h) {
			continue
		}
		report.Total.Apply(h)
		if key, ok := spec.key(h); ok {
			summary := current[key]
			summary.Apply(h)
			current[key] = summary
		} else {
			report.Unassigned.Apply(h)
		}
	}

	for key, summary := range current {
		report.Rows = append(report.Rows, RollupRow{key, summary})
	}
	slices.SortFunc(report.Rows, func(a, b RollupRow) int {
		if spec.Dimension == ByPolicy {
			if order := cmp.Compare(len(a.Key), len(b.Key)); order != 0 {
				return order
			}
		}
		return cmp.Compare(a.Key, b.Key)
	})
	return report
}

type LedgerStats struct {
	Receipts        int        `json:"receipts"`
	FirstFinishedAt *time.Time `json:"first_finished_at,omitempty"`
	LastFinishedAt  *time.Time `json:"last_finished_at,omitempty"`
}

func (l *Ledger) Stats() LedgerStats {
	l.mu.RLock()
	defer l.mu.RUnlock()
	count := len(l.order)
	if count == 0 {
		return LedgerStats{}
	}
	first, last := l.order[count-1].FinishedAt, l.order[0].FinishedAt
	return LedgerStats{count, &first, &last}
}
