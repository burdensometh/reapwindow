package control

import (
	"context"
	"errors"
	"log"
	"slices"
	"strings"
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
	events          []settlement.Event
	changed         chan struct{}
	outcomes        chan stageResult
	cancelRequested bool
	// stopGate closes the first time a stage fails under failure_mode "stop".
	// It is distinct from ctx: ctx cancellation also signals user cancellation
	// and terminates running workers, while the gate only prevents unlaunched
	// stages from starting so in-flight stages can settle naturally.
	stopGate      chan struct{}
	stopOnce      sync.Once
	firstFailure  string
	firstFailedAt time.Time
	terminal      *settlement.Receipt
	publishError  string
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

func newJob(e *Engine, a settlement.Admission) *job {
	ctx, stop := context.WithCancel(e.ctx)
	j := &job{
		engine: e, admission: a, ctx: ctx, stop: stop, graph: stages.NewGraph(a.Spec),
		live: make(map[string]*running), lines: make(map[string]settlement.StageLine),
		outcomes: make(chan stageResult, len(a.Spec.Stages)), changed: make(chan struct{}),
		stopGate: make(chan struct{}),
	}
	j.event("", "admitted", "", "")
	return j
}

// failFast reports whether this run stops scheduling after a stage failure.
func (j *job) failFast() bool {
	return j.admission.Spec.FailureMode == "stop"
}

// stopScheduling closes the fail-fast gate. Callers hold j.mu.
func (j *job) stopScheduling() {
	j.stopOnce.Do(func() { close(j.stopGate) })
}

func (j *job) schedulingStopped() bool {
	select {
	case <-j.stopGate:
		return true
	default:
		return false
	}
}

// stillReserved reports whether a reserved stage remains launchable. The
// scheduler can flip a Starting node to Canceled while its goroutine is
// blocked on a shared slot; that transition is the authoritative stop signal.
func (j *job) stillReserved(key string) bool {
	j.mu.Lock()
	defer j.mu.Unlock()
	state, ok := j.graph.State(key)
	return ok && state.Status == stages.Starting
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
		j.checkpoint()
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

const (
	stopSchedulingReason = "failure mode stopped scheduling"
	canceledByFailure    = "stopped before worker started: " + stopSchedulingReason
)

func (j *job) schedule() {
	now := time.Now().UTC()
	for _, change := range j.graph.Propagate(now) {
		j.event(change.Key, "predecessor_blocked", change.To, "")
	}

	// User cancellation stops everything, including running workers.
	if j.ctx.Err() != nil {
		for _, change := range j.graph.CancelPending("run canceled", now) {
			j.event(change.Key, "stage_skipped", change.To, "run canceled")
		}
		return
	}

	// Fail-fast: once the first failure is confirmed, no stage that has not
	// actually launched may start. Reserved stages still waiting on a shared
	// slot are canceled together with the pending ones, each carrying the
	// identity of the stages blocking it.
	if j.failFast() && j.schedulingStopped() {
		j.skipUnlaunched(now)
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

// skipUnlaunched cancels every pending or reserved-but-unlaunched stage and
// records the predecessor chain that blocks it. Callers hold j.mu.
func (j *job) skipUnlaunched(now time.Time) {
	for _, change := range j.graph.CancelPending(stopSchedulingReason, now) {
		blockers := j.graph.Blockers(change.Key)
		roots := j.graph.FailureRoots(change.Key)
		reason := stopSchedulingReason
		if len(roots) > 0 {
			reason = "upstream stage failed: " + strings.Join(roots, ",")
		}
		if out, ok := j.graph.State(change.Key); ok {
			out.Reason = reason
			out.BlockedBy = blockers
			j.graph.SetOutcome(out)
		}
		j.event(change.Key, "stage_skipped", change.To, reason)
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

	// A reserved stage can be canceled while still queued for a shared slot.
	// Its goroutine then returns without ever launching a worker; the graph
	// already carries the authoritative skipped outcome, so drop the result.
	if state, ok := j.graph.State(result.key); ok && state.Status == stages.Canceled {
		delete(j.live, result.key)
		return
	}

	if err := j.graph.Finish(result.key, result.status, result.reason, time.Now().UTC()); err != nil {
		log.Printf("run %s: %v", j.admission.ID, err)
		return
	}
	delete(j.live, result.key)
	outcome, _ := j.graph.State(result.key)
	charge := j.engine.policies.Current().Price(result.usage)
	j.lines[result.key] = settlement.StageLine{
		Outcome: outcome, Usage: result.usage, Charge: charge,
		Output: result.output, Artifact: result.artifact,
	}

	if result.status == stages.Failed || result.status == stages.TimedOut {
		if j.firstFailure == "" {
			j.firstFailure = result.key
			if !outcome.FinishedAt.IsZero() {
				j.firstFailedAt = outcome.FinishedAt
			} else {
				j.firstFailedAt = time.Now().UTC()
			}
		}
		if j.failFast() {
			j.stopScheduling()
		}
	}
	j.event(result.key, "stage_closed", result.status, result.reason)
	j.checkpoint()
}

// checkpoint persists the current stage lines and events. The run loop also
// calls this after scheduling, so skips and failure-order events are durable
// even if the service stops before another stage closes.
func (j *job) checkpoint() {
	checkpoint := settlement.Checkpoint{
		Version: settlement.Version, ID: j.admission.ID, At: time.Now().UTC(),
		Stages: j.stageLines(false), Events: slices.Clone(j.events),
		FirstFailureStage: j.firstFailure, FirstFailureAt: j.firstFailedAt,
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
		FirstFailureStage: j.firstFailure, FirstFailureAt: j.firstFailedAt,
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
