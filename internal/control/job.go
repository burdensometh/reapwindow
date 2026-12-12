package control

import (
	"context"
	"errors"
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
	// policy is the immutable revision pinned when the run was admitted. All
	// charges and live estimates for this job resolve through it, so a later
	// rate change never reaches an already admitted run.
	policy usage.Policy
	ctx    context.Context
	stop   context.CancelFunc

	mu              sync.Mutex
	graph           *stages.Graph
	live            map[string]*running
	lines           map[string]settlement.StageLine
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
	usage    usage.Reading
	artifact settlement.ArtifactPair
}

func newJob(e *Engine, a settlement.Admission, p usage.Policy) *job {
	ctx, stop := context.WithCancel(e.ctx)
	j := &job{
		engine: e, admission: a, policy: p, ctx: ctx, stop: stop, graph: stages.NewGraph(a.Spec),
		live: make(map[string]*running), lines: make(map[string]settlement.StageLine),
		outcomes: make(chan stageResult, len(a.Spec.Stages)), changed: make(chan struct{}),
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
		input := j.material(stage.InputFrom)
		if err := j.graph.Start(stage.Key, len(input)); err != nil {
			log.Printf("run %s: %v", j.admission.ID, err)
			continue
		}
		j.event(stage.Key, "reserved", stages.Starting, "")
		go j.runStage(stage, input)
	}
}

func (j *job) material(key string) []byte {
	if key == "" {
		return nil
	}
	return slices.Clone(j.lines[key].Output.Stdout.Preview)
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
	charge := j.policy.Price(result.usage)
	j.lines[result.key] = settlement.StageLine{
		Outcome: outcome, Usage: result.usage, Charge: charge,
		Output: result.output, Artifact: result.artifact,
	}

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
			line.Charge = j.policy.Price(line.Usage)
		}
		// Stages that never started a process carry no usage and never went
		// through pricing; stamp the pinned version anyway so every line item
		// identifies the revision it was (or would be) settled under.
		if line.Charge.PolicyVersion == 0 {
			line.Charge.PolicyVersion = j.policy.Version
		}
		lines = append(lines, line)
	}
	return lines
}

func (j *job) publish() {
	j.mu.Lock()
	policy := j.policy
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
	Policy          *usage.Policy          `json:"policy,omitempty"`
	Stages          []settlement.StageLine `json:"stages"`
	Totals          usage.Totals           `json:"totals"`
	LastEvent       uint64                 `json:"last_event"`
	Error           string                 `json:"error,omitempty"`
}

func (j *job) view() View {
	j.mu.Lock()
	defer j.mu.Unlock()

	if j.terminal != nil {
		v := j.engine.finalView(*j.terminal)
		v.CancelRequested = j.cancelRequested
		return v
	}

	lines := j.stageLines(true)
	var totals usage.Totals
	for _, line := range lines {
		totals.Apply(line.Usage, line.Charge)
	}
	policy := j.policy
	return View{
		Admission: j.admission, Status: stages.Running,
		CancelRequested: j.cancelRequested, PolicyVersion: policy.Version, Policy: &policy,
		Stages: lines, Totals: totals, LastEvent: uint64(len(j.events)), Error: j.publishError,
	}
}

func (e *Engine) finalView(r settlement.Receipt) View {
	policy := e.policyFor(r.PolicyVersion)
	return View{
		Admission: r.Admission, Status: r.Status, Durable: true,
		FinishedAt: &r.FinishedAt, PolicyVersion: r.PolicyVersion, Policy: &policy,
		Stages: r.Stages, Totals: r.Totals, LastEvent: uint64(len(r.Events)),
	}
}
