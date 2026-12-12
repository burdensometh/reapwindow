package stages

import (
	"fmt"
	"slices"
	"time"

	"reapwindow/internal/launch"
)

type Status string

const (
	Pending     Status = "pending"
	Starting    Status = "starting"
	Running     Status = "running"
	Exited      Status = "exited"
	Succeeded   Status = "succeeded"
	Failed      Status = "failed"
	Blocked     Status = "blocked"
	Canceled    Status = "canceled"
	TimedOut    Status = "timed_out"
	Interrupted Status = "interrupted"
)

func (s Status) Terminal() bool {
	switch s {
	case Succeeded, Failed, Blocked, Canceled, TimedOut, Interrupted:
		return true
	default:
		return false
	}
}

type Outcome struct {
	Key          string       `json:"key"`
	Status       Status       `json:"status"`
	PID          int          `json:"pid,omitempty"`
	StartedAt    time.Time    `json:"started_at,omitempty"`
	ExitedAt     time.Time    `json:"exited_at,omitempty"`
	FinishedAt   time.Time    `json:"finished_at,omitempty"`
	Exit         *launch.Exit `json:"exit,omitempty"`
	Reason       string       `json:"reason,omitempty"`
	BlockedBy    []string     `json:"blocked_by,omitempty"`
	MaterialFrom string       `json:"material_from,omitempty"`
	InputBytes   int          `json:"input_bytes,omitempty"`
	InputSHA256  string       `json:"input_sha256,omitempty"`
	InputIssue   string       `json:"input_issue,omitempty"`
}

type Transition struct {
	Key  string
	From Status
	To   Status
}

type Graph struct {
	nodes     []node
	positions map[string]int
}

type node struct {
	spec    Stage
	outcome Outcome
}

func NewGraph(spec Spec) *Graph {
	g := &Graph{
		nodes:     make([]node, 0, len(spec.Stages)),
		positions: make(map[string]int, len(spec.Stages)),
	}
	for i, stage := range spec.Stages {
		g.positions[stage.Key] = i
		g.nodes = append(g.nodes, node{stage, Outcome{
			Key: stage.Key, Status: Pending, MaterialFrom: stage.InputFrom,
		}})
	}
	return g
}

func (g *Graph) State(key string) (Outcome, bool) {
	idx, ok := g.positions[key]
	if !ok {
		return Outcome{}, false
	}
	return cloneOutcome(g.nodes[idx].outcome), true
}

func (g *Graph) Outcomes() []Outcome {
	result := make([]Outcome, 0, len(g.nodes))
	for _, node := range g.nodes {
		result = append(result, cloneOutcome(node.outcome))
	}
	return result
}

func cloneOutcome(out Outcome) Outcome {
	out.BlockedBy = slices.Clone(out.BlockedBy)
	if out.Exit != nil {
		copied := *out.Exit
		out.Exit = &copied
	}
	return out
}

func (g *Graph) Ready(limit int) []Stage {
	if limit <= 0 {
		return nil
	}
	ready := make([]Stage, 0, min(limit, len(g.nodes)))
	for _, node := range g.nodes {
		if node.outcome.Status != Pending {
			continue
		}
		allOK := true
		for _, predecessor := range node.spec.DependsOn {
			if g.nodes[g.positions[predecessor]].outcome.Status != Succeeded {
				allOK = false
				break
			}
		}
		if allOK {
			ready = append(ready, node.spec)
			if len(ready) == limit {
				return ready
			}
		}
	}
	return ready
}

func (g *Graph) reserve(key string, to Status) (*Outcome, error) {
	idx, ok := g.positions[key]
	if !ok {
		return nil, fmt.Errorf("unknown stage %s", key)
	}
	outcome := &g.nodes[idx].outcome
	if !allowed(outcome.Status, to) {
		return nil, fmt.Errorf("stage %s: invalid transition %s -> %s", key, outcome.Status, to)
	}
	outcome.Status = to
	return outcome, nil
}

func allowed(from, to Status) bool {
	switch from {
	case Pending:
		return to == Starting || to == Blocked || to == Canceled || to == Failed
	case Starting:
		return to == Running || to == Failed || to == Canceled
	case Running:
		return to == Exited
	case Exited:
		return to == Succeeded || to == Failed || to == Canceled || to == TimedOut
	default:
		return false
	}
}

func (g *Graph) Start(key string, inputBytes int, inputSHA256 string) error {
	out, err := g.reserve(key, Starting)
	if err == nil {
		out.InputBytes = inputBytes
		out.InputSHA256 = inputSHA256
	}
	return err
}

// SetInputIssue records why material capture could not satisfy a stage's
// input_from, so a skipped consumer's reason is distinguishable from an
// ordinary blocked branch.
func (g *Graph) SetInputIssue(key, issue string) error {
	idx, ok := g.positions[key]
	if !ok {
		return fmt.Errorf("unknown stage %s", key)
	}
	g.nodes[idx].outcome.InputIssue = issue
	return nil
}

func (g *Graph) MarkRunning(key string, pid int, started time.Time) error {
	out, err := g.reserve(key, Running)
	if err == nil {
		out.PID = pid
		out.StartedAt = started
	}
	return err
}

func (g *Graph) MarkExit(key string, exit launch.Exit) error {
	out, err := g.reserve(key, Exited)
	if err == nil {
		out.ExitedAt = exit.At
		out.Exit = &exit
	}
	return err
}

func (g *Graph) Finish(key string, state Status, reason string, now time.Time) error {
	out, err := g.reserve(key, state)
	if err == nil {
		out.FinishedAt = now
		out.Reason = reason
	}
	return err
}

func (g *Graph) Propagate(now time.Time) []Transition {
	var changes []Transition
	for {
		before := len(changes)
		for i := range g.nodes {
			n := &g.nodes[i]
			if n.outcome.Status != Pending {
				continue
			}
			var blockers []string
			for _, dep := range n.spec.DependsOn {
				state := g.nodes[g.positions[dep]].outcome.Status
				if state.Terminal() && state != Succeeded {
					blockers = append(blockers, dep)
				}
			}
			if len(blockers) > 0 {
				n.outcome.Status = Blocked
				n.outcome.BlockedBy = blockers
				n.outcome.Reason = "predecessor did not succeed"
				n.outcome.FinishedAt = now
				changes = append(changes, Transition{n.spec.Key, Pending, Blocked})
			}
		}
		if len(changes) == before {
			return changes
		}
	}
}

func (g *Graph) CancelPending(reason string, now time.Time) []Transition {
	var changes []Transition
	for i := range g.nodes {
		n := &g.nodes[i]
		if n.outcome.Status != Pending {
			continue
		}
		n.outcome.Status = Canceled
		n.outcome.Reason = reason
		n.outcome.FinishedAt = now
		changes = append(changes, Transition{n.spec.Key, Pending, Canceled})
	}
	return changes
}

func (g *Graph) Busy() int {
	count := 0
	for _, n := range g.nodes {
		if n.outcome.Status != Pending && !n.outcome.Status.Terminal() {
			count++
		}
	}
	return count
}

func (g *Graph) Done() bool {
	for _, n := range g.nodes {
		if !n.outcome.Status.Terminal() {
			return false
		}
	}
	return true
}

func Result(outcomes []Outcome) Status {
	result := Succeeded
	for _, out := range outcomes {
		switch out.Status {
		case Failed, TimedOut:
			return Failed
		case Blocked:
			if result == Succeeded {
				result = Failed
			}
		case Interrupted:
			if result != Failed {
				result = Interrupted
			}
		case Canceled:
			if result == Succeeded {
				result = Canceled
			}
		}
	}
	return result
}
