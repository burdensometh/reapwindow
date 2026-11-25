package stages

import (
	"cmp"
	"slices"
	"time"
)

type Interval struct {
	Key         string    `json:"key"`
	Status      Status    `json:"status"`
	ProcessNS   int64     `json:"process_ns"`
	PostExitNS  int64     `json:"post_exit_ns"`
	ReadyAfter  time.Time `json:"ready_after"`
	ReadyKnown  bool      `json:"ready_known"`
	ReadyWaitNS int64     `json:"ready_wait_ns"`
	OverlapNS   int64     `json:"overlap_ns"`
	PID         int       `json:"pid,omitempty"`
}

type PhaseWindow struct {
	From      time.Time `json:"from"`
	Until     time.Time `json:"until"`
	Processes int       `json:"processes"`
}

type Timeline struct {
	AsOf           time.Time     `json:"as_of"`
	AcceptedAt     time.Time     `json:"accepted_at"`
	WallNS         int64         `json:"wall_ns"`
	FirstStartAt   *time.Time    `json:"first_start_at,omitempty"`
	LastExitAt     *time.Time    `json:"last_exit_at,omitempty"`
	Intervals      []Interval    `json:"intervals"`
	Windows        []PhaseWindow `json:"windows"`
	PeakProcesses  int           `json:"peak_processes"`
	ProcessUnionNS int64         `json:"process_union_ns"`
	ProcessSumNS   int64         `json:"process_sum_ns"`
}

type boundary struct {
	at    time.Time
	delta int
}

func BuildTimeline(spec Spec, states []Outcome, accepted, asOf time.Time) Timeline {
	t := Timeline{
		AsOf: asOf, AcceptedAt: accepted, WallNS: span(accepted, asOf),
		Intervals: make([]Interval, 0, len(states)),
		Windows:   make([]PhaseWindow, 0),
	}

	byKey := make(map[string]Outcome, len(states))
	limits := make([]boundary, 0, 2*len(states))
	for _, state := range states {
		byKey[state.Key] = state
		stop := state.ExitedAt
		if stop.IsZero() {
			stop = asOf
		} else if t.LastExitAt == nil || stop.After(*t.LastExitAt) {
			exit := stop
			t.LastExitAt = &exit
		}
		if state.StartedAt.IsZero() || stop.Before(state.StartedAt) {
			continue
		}
		if t.FirstStartAt == nil || state.StartedAt.Before(*t.FirstStartAt) {
			start := state.StartedAt
			t.FirstStartAt = &start
		}
		if stop.After(state.StartedAt) {
			limits = append(limits, boundary{state.StartedAt, 1}, boundary{stop, -1})
		}
	}
	t.Windows = concurrency(limits)
	for _, window := range t.Windows {
		duration := span(window.From, window.Until)
		t.PeakProcesses = max(t.PeakProcesses, window.Processes)
		if window.Processes > 0 {
			t.ProcessUnionNS += duration
			t.ProcessSumNS += duration * int64(window.Processes)
		}
	}

	for _, stage := range spec.Stages {
		state, ok := byKey[stage.Key]
		if !ok {
			continue
		}
		in := interval(stage, state, accepted, asOf, byKey)
		end := state.ExitedAt
		if end.IsZero() {
			end = asOf
		}
		if !state.StartedAt.IsZero() && end.After(state.StartedAt) {
			in.OverlapNS = overlap(t.Windows, state.StartedAt, end)
		}
		t.Intervals = append(t.Intervals, in)
	}

	return t
}

func interval(stage Stage, st Outcome, accepted, asOf time.Time, all map[string]Outcome) Interval {
	i := Interval{Key: stage.Key, Status: st.Status, PID: st.PID}
	if !st.StartedAt.IsZero() {
		if st.ExitedAt.IsZero() {
			i.ProcessNS = span(st.StartedAt, asOf)
		} else {
			i.ProcessNS = span(st.StartedAt, st.ExitedAt)
			end := st.FinishedAt
			if end.IsZero() {
				end = asOf
			}
			i.PostExitNS = span(st.ExitedAt, end)
		}
	}

	ready := accepted
	for _, dep := range stage.DependsOn {
		parent := all[dep]
		if parent.Status != Succeeded || parent.FinishedAt.IsZero() {
			return i
		}
		if parent.FinishedAt.After(ready) {
			ready = parent.FinishedAt
		}
	}
	i.ReadyKnown = true
	i.ReadyAfter = ready
	switch {
	case !st.StartedAt.IsZero():
		i.ReadyWaitNS = span(ready, st.StartedAt)
	case !st.FinishedAt.IsZero():
		i.ReadyWaitNS = span(ready, st.FinishedAt)
	default:
		i.ReadyWaitNS = span(ready, asOf)
	}
	return i
}

func concurrency(limits []boundary) []PhaseWindow {
	windows := make([]PhaseWindow, 0, len(limits))
	if len(limits) == 0 {
		return windows
	}
	slices.SortFunc(limits, func(a, b boundary) int {
		if order := a.at.Compare(b.at); order != 0 {
			return order
		}
		return cmp.Compare(a.delta, b.delta)
	})
	cursor := limits[0].at
	running := 0
	for i := 0; i < len(limits); {
		next := limits[i].at
		if next.After(cursor) {
			windows = addWindow(windows, cursor, next, running)
		}
		for i < len(limits) && limits[i].at.Equal(next) {
			running += limits[i].delta
			i++
		}
		cursor = next
	}
	return windows
}

func addWindow(list []PhaseWindow, begin, end time.Time, running int) []PhaseWindow {
	n := len(list)
	if n > 0 && list[n-1].Processes == running && list[n-1].Until.Equal(begin) {
		list[n-1].Until = end
		return list
	}
	return append(list, PhaseWindow{begin, end, running})
}

func overlap(windows []PhaseWindow, begin, end time.Time) int64 {
	var total int64
	for _, window := range windows {
		if window.Processes < 2 {
			continue
		}
		left, right := begin, end
		if window.From.After(left) {
			left = window.From
		}
		if window.Until.Before(right) {
			right = window.Until
		}
		total += span(left, right)
	}
	return total
}

func span(begin, end time.Time) int64 {
	return max(end.Sub(begin).Nanoseconds(), 0)
}
