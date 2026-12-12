package control

import (
	"context"
	"errors"
	"fmt"
	"log"
	"slices"
	"sync"
	"time"

	"reapwindow/internal/drain"
	"reapwindow/internal/settlement"
	"reapwindow/internal/stages"
	"reapwindow/internal/usage"
)

type job struct {
	engine    *Engine
	admission settlement.Admission
	ctx       context.Context
	stop      context.CancelFunc

	mu              sync.Mutex
	graph           *stages.Graph
	live            map[string]*running
	lines           map[string]settlement.StageLine
	materials       map[string]drain.Material
	materialSources map[string]bool
	events          []settlement.Event
	changed         chan struct{}
	outcomes        chan stageResult
	cancelRequested bool
	failed          bool
	terminal        *settlement.Receipt
	publishError    string
}

type running struct {
	observer  *usage.Observer
	collector *drain.Collector
}

type stageResult struct {
	key      string
	status   stages.Status
	reason   string
	output   drain.Pair
	material drain.Material
	usage    usage.Reading
	artifact settlement.ArtifactPair
}

func newJob(e *Engine, a settlement.Admission) *job {
	ctx, stop := context.WithCancel(e.ctx)
	j := &job{
		engine: e, admission: a, ctx: ctx, stop: stop, graph: stages.NewGraph(a.Spec),
		live: make(map[string]*running), lines: make(map[string]settlement.StageLine),
		materials: make(map[string]drain.Material), materialSources: make(map[string]bool),
		outcomes: make(chan stageResult, len(a.Spec.Stages)), changed: make(chan struct{}),
	}
	for _, stage := range a.Spec.Stages {
		if stage.InputFrom != "" {
			j.materialSources[stage.InputFrom] = true
		}
	}
	j.event("", "admitted", "", "")
	return j
}

func (j *job) event(stage, kind string, status stages.Status, detail string) {
	j.events = append(j.events, settlement.Event{
		Seq: uint64(len(j.events) + 1), At: time.Now().UTC(),
		Stage: stage, Kind: kind, Status: status, Detail: detail,
	})
	j.notify()
}

func (j *job) requestCancel() error {
	j.mu.Lock()
	defer j.mu.Unlock()
	if j.terminal != nil {
		return ErrTerminal
	}
	if !j.cancelRequested {
		j.cancelRequested = true
		j.event("", "cancel_requested", stages.Canceled, "")
		j.stop()
	}
	return nil
}

func (j *job) observers() []*usage.Observer {
	j.mu.Lock()
	defer j.mu.Unlock()

	result := make([]*usage.Observer, 0, len(j.live))
	for _, stage := range j.admission.Spec.Stages {
		if r, ok := j.live[stage.Key]; ok {
			result = append(result, r.observer)
		}
	}
	return result
}

func (j *job) run() {
	canceled := j.ctx.Done()
	for {
		j.mu.Lock()
		j.schedule()
		done := j.graph.Done()
		j.mu.Unlock()
		if done {
			break
		}

		select {
		case result := <-j.outcomes:
			j.complete(result)
		case <-canceled:
			canceled = nil
		}
	}
	j.publish()
}

func (j *job) schedule() {
	now := time.Now().UTC()
	for _, change := range j.graph.Propagate(now) {
		j.event(change.Key, "predecessor_blocked", change.To, "")
	}
	if j.ctx.Err() != nil || j.failed && j.admission.Spec.FailureMode == "stop" {
		reason := "run canceled"
		if j.ctx.Err() == nil {
			reason = "failure mode stopped scheduling"
		}
		for _, change := range j.graph.CancelPending(reason, now) {
			j.event(change.Key, "stage_skipped", change.To, reason)
		}
		return
	}

	ready := j.graph.Ready(j.admission.Spec.Parallel - j.graph.Busy())
	for _, stage := range ready {
		input, issue := j.material(stage.InputFrom)
		if issue != "" {
			_ = j.graph.SetInputIssue(stage.Key, issue)
			if err := j.graph.Finish(stage.Key, stages.Failed, issue, time.Now().UTC()); err != nil {
				log.Printf("run %s: %v", j.admission.ID, err)
				continue
			}
			j.failed = true
			j.event(stage.Key, "stage_skipped", stages.Failed, issue)
			continue
		}
		if err := j.graph.Start(stage.Key, len(input.Data), input.SHA256); err != nil {
			log.Printf("run %s: %v", j.admission.ID, err)
			continue
		}
		j.event(stage.Key, "reserved", stages.Starting, "")
		go j.runStage(stage, input.Data)
	}
}

// material returns the complete stdout of the named predecessor, or a
// non-empty issue when that predecessor did not produce a complete, bounded
// stream. A preview is never substituted for the whole stream.
func (j *job) material(key string) (drain.Material, string) {
	if key == "" {
		return drain.Material{}, ""
	}
	m := j.materials[key]
	if m.Deliverable {
		// Each recipient owns its copy so concurrent readers of the same
		// upstream artifact cannot observe shared state.
		m.Data = slices.Clone(m.Data)
		return m, ""
	}
	reason := m.Reason
	if reason == "" {
		reason = "upstream material unavailable"
	}
	return drain.Material{}, fmt.Sprintf("input_from %s: %s", key, reason)
}

func (j *job) complete(result stageResult) {
	j.mu.Lock()
	defer j.mu.Unlock()
	if err := j.graph.Finish(result.key, result.status, result.reason, time.Now().UTC()); err != nil {
		log.Printf("run %s: %v", j.admission.ID, err)
		return
	}
	delete(j.live, result.key)
	outcome, _ := j.graph.State(result.key)
	charge := j.engine.policies.Current().Price(result.usage)
	line := settlement.StageLine{
		Outcome: outcome, Usage: result.usage, Charge: charge,
		Output: result.output, Artifact: result.artifact,
	}
	if result.material.Captured {
		m := result.material
		line.Material = &m
	}
	j.lines[result.key] = line
	j.materials[result.key] = result.material

	if result.status == stages.Failed || result.status == stages.TimedOut {
		j.failed = true
	}
	j.event(result.key, "stage_closed", result.status, result.reason)
	checkpoint := settlement.Checkpoint{
		Version: settlement.Version, ID: j.admission.ID, At: time.Now().UTC(),
		Stages: j.stageLines(false), Events: slices.Clone(j.events),
	}
	if err := j.engine.ledger.SaveProgress(checkpoint); err != nil {
		log.Printf("run %s: save progress: %v", j.admission.ID, err)
		j.event("", "checkpoint_error", "", err.Error())
	}
}

func (j *job) stageLines(observe bool) []settlement.StageLine {
	progress := j.graph.Outcomes()
	lines := make([]settlement.StageLine, 0, len(progress))
	for _, state := range progress {
		line := j.lines[state.Key]
		line.Outcome = state
		if live, ok := j.live[state.Key]; ok && observe {
			line.Usage = live.observer.Read()
			line.Output = live.collector.Snapshot()
			line.Charge = j.engine.policies.Current().Price(line.Usage)
		}
		lines = append(lines, line)
	}
	return lines
}

func (j *job) publish() {
	j.mu.Lock()
	policy := j.engine.policies.Current()
	lines := j.stageLines(false)
	var totals usage.Totals
	for _, line := range lines {
		totals.Apply(line.Usage, line.Charge)
	}
	status := stages.Result(j.graph.Outcomes())
	j.event("", "run_closed", status, "")
	r := settlement.Receipt{
		Version: settlement.Version, Admission: j.admission,
		FinishedAt: time.Now().UTC(), Status: status, PolicyVersion: policy.Version,
		Stages: lines, Totals: totals, Events: slices.Clone(j.events),
	}
	j.mu.Unlock()

	if err := j.persistReceipt(r); err != nil {
		j.mu.Lock()
		j.publishError = err.Error()
		j.notify()
		j.mu.Unlock()
		log.Printf("run %s: publish: %v", j.admission.ID, err)
		return
	}

	j.mu.Lock()
	j.terminal = &r
	j.notify()
	j.mu.Unlock()
	if err := j.engine.ledger.ClearAdmission(j.admission.ID); err != nil {
		log.Printf("run %s: clear admission: %v", j.admission.ID, err)
	}
	if err := j.engine.ledger.ReleaseWork(j.admission.ID); err != nil {
		log.Printf("run %s: clear work: %v", j.admission.ID, err)
	}
}

func (j *job) persistReceipt(r settlement.Receipt) error {
	var last error
	for _, wait := range []time.Duration{0, 25 * time.Millisecond, 100 * time.Millisecond, 400 * time.Millisecond} {
		if wait > 0 {
			time.Sleep(wait)
		}
		if err := j.engine.ledger.Publish(r); err != nil {
			last = err
			continue
		}
		return nil
	}
	return errors.Join(errors.New("terminal receipt was not stored"), last)
}

type View struct {
	Admission       settlement.Admission   `json:"admission"`
	Status          stages.Status          `json:"status"`
	CancelRequested bool                   `json:"cancel_requested"`
	Durable         bool                   `json:"durable"`
	FinishedAt      *time.Time             `json:"finished_at,omitempty"`
	PolicyVersion   uint64                 `json:"policy_version"`
	Stages          []settlement.StageLine `json:"stages"`
	Totals          usage.Totals           `json:"totals"`
	LastEvent       uint64                 `json:"last_event"`
	Error           string                 `json:"error,omitempty"`
}

func (j *job) view() View {
	j.mu.Lock()
	defer j.mu.Unlock()

	if j.terminal != nil {
		v := finalView(*j.terminal)
		v.CancelRequested = j.cancelRequested
		return v
	}

	lines := j.stageLines(true)
	var totals usage.Totals
	for _, line := range lines {
		totals.Apply(line.Usage, line.Charge)
	}
	return View{
		Admission: j.admission, Status: stages.Running,
		CancelRequested: j.cancelRequested, PolicyVersion: j.engine.policies.Current().Version,
		Stages: lines, Totals: totals, LastEvent: uint64(len(j.events)), Error: j.publishError,
	}
}

func finalView(r settlement.Receipt) View {
	return View{
		Admission: r.Admission, Status: r.Status, Durable: true,
		FinishedAt: &r.FinishedAt, PolicyVersion: r.PolicyVersion,
		Stages: r.Stages, Totals: r.Totals, LastEvent: uint64(len(r.Events)),
	}
}
