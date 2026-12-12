// Package settlement owns durable admissions, checkpoints and terminal receipts.
package settlement

import (
	"encoding/hex"
	"fmt"
	"slices"
	"time"

	"reapwindow/internal/drain"
	"reapwindow/internal/stages"
	"reapwindow/internal/usage"
)

const Version = 1

type Admission struct {
	Version           int         `json:"version"`
	ID                string      `json:"id"`
	AcceptedAt        time.Time   `json:"accepted_at"`
	Spec              stages.Spec `json:"spec"`
	InputHash         string      `json:"input_hash"`
	PolicyAtAdmission uint64      `json:"policy_at_admission"`
}

func (a Admission) Validate() error {
	if a.Version != Version || !ValidID(a.ID) || a.AcceptedAt.IsZero() || a.PolicyAtAdmission == 0 {
		return fmt.Errorf("invalid admission header for %q", a.ID)
	}
	if _, err := stages.Normalize(a.Spec); err != nil {
		return fmt.Errorf("admission %s: %w", a.ID, err)
	}
	if a.Spec.Fingerprint() != a.InputHash {
		return fmt.Errorf("admission %s fingerprint mismatch", a.ID)
	}
	return nil
}

func ValidID(id string) bool {
	if len(id) != 24 {
		return false
	}
	for i := range id {
		if ch := id[i]; !(ch >= '0' && ch <= '9' || ch >= 'a' && ch <= 'f') {
			return false
		}
	}
	return true
}

type Event struct {
	Seq    uint64        `json:"seq"`
	At     time.Time     `json:"at"`
	Stage  string        `json:"stage,omitempty"`
	Kind   string        `json:"kind"`
	Status stages.Status `json:"status,omitempty"`
	Detail string        `json:"detail,omitempty"`
}

type StageLine struct {
	Outcome  stages.Outcome `json:"outcome"`
	Usage    usage.Reading  `json:"usage"`
	Charge   usage.Charge   `json:"charge"`
	Output   drain.Pair     `json:"output"`
	Artifact ArtifactPair   `json:"artifact"`
}

type Artifact struct {
	Offset int64  `json:"offset"`
	Length int    `json:"length"`
	SHA256 string `json:"sha256"`
}

type ArtifactPair struct {
	Stdout Artifact `json:"stdout"`
	Stderr Artifact `json:"stderr"`
}

func (p ArtifactPair) Get(stream drain.Stream) Artifact {
	if stream == drain.Stderr {
		return p.Stderr
	}
	return p.Stdout
}

type Checkpoint struct {
	Version int         `json:"version"`
	ID      string      `json:"id"`
	At      time.Time   `json:"at"`
	Stages  []StageLine `json:"stages"`
	Events  []Event     `json:"events"`
}

type Receipt struct {
	Version       int           `json:"version"`
	Admission     Admission     `json:"admission"`
	Status        stages.Status `json:"status"`
	FinishedAt    time.Time     `json:"finished_at"`
	PolicyVersion uint64        `json:"policy_version"`
	Stages        []StageLine   `json:"stages"`
	Events        []Event       `json:"events"`
	Totals        usage.Totals  `json:"totals"`
}

func (r Receipt) Validate() error {
	if r.Version != Version || !r.Status.Terminal() || r.FinishedAt.IsZero() || r.PolicyVersion == 0 {
		return fmt.Errorf("invalid receipt header for %q", r.Admission.ID)
	}
	if err := r.Admission.Validate(); err != nil {
		return err
	}
	if len(r.Stages) != len(r.Admission.Spec.Stages) {
		return fmt.Errorf("receipt %s stage count differs from admission", r.Admission.ID)
	}
	for i, stage := range r.Stages {
		if stage.Outcome.Key != r.Admission.Spec.Stages[i].Key || !stage.Outcome.Status.Terminal() {
			return fmt.Errorf("receipt %s has invalid outcome at position %d", r.Admission.ID, i)
		}
		if err := validateArtifact(stage.Artifact.Stdout); err != nil {
			return err
		}
		if err := validateArtifact(stage.Artifact.Stderr); err != nil {
			return err
		}
	}
	for i, event := range r.Events {
		if event.Seq != uint64(i)+1 || event.At.IsZero() {
			return fmt.Errorf("receipt %s has invalid event at position %d", r.Admission.ID, i)
		}
	}

	var expected usage.Totals
	for _, line := range r.Stages {
		expected.Apply(line.Usage, line.Charge)
	}
	if expected != r.Totals {
		return fmt.Errorf("receipt %s totals differ from line items", r.Admission.ID)
	}
	return nil
}

func validateArtifact(a Artifact) error {
	if a.SHA256 == "" && a.Offset == 0 && a.Length == 0 {
		return nil
	}
	sum, err := hex.DecodeString(a.SHA256)
	if err != nil || len(sum) != 32 || a.Offset < 0 || a.Length < 0 || a.Length > 65536 {
		return fmt.Errorf("invalid preview artifact")
	}
	return nil
}

func (r Receipt) Stage(key string) (StageLine, bool) {
	i := slices.IndexFunc(r.Stages, func(stage StageLine) bool {
		return stage.Outcome.Key == key
	})
	if i < 0 {
		return StageLine{}, false
	}
	return r.Stages[i], true
}

// Recovered closes a run the service stopped before a terminal receipt,
// using only durable evidence: the last saved checkpoint and the set of
// stages that left a workspace behind. A stage with a recorded terminal
// outcome keeps its result, usage, charge and retained output. A stage
// provably in flight is interrupted; a stage without any durable trace of
// starting is canceled. Recovery never executes the admitted work again.
func Recovered(admission Admission, progress *Checkpoint, started map[string]bool, now time.Time) Receipt {
	var lines map[string]StageLine
	var events []Event
	if progress != nil {
		lines = make(map[string]StageLine, len(progress.Stages))
		for _, line := range progress.Stages {
			lines[line.Outcome.Key] = line
		}
		events = slices.Clone(progress.Events)
	}

	states := make([]StageLine, 0, len(admission.Spec.Stages))
	outcomes := make([]stages.Outcome, 0, len(admission.Spec.Stages))
	seq := uint64(len(events))
	closeStage := func(spec stages.Stage, status stages.Status, reason string) StageLine {
		seq++
		events = append(events, Event{
			Seq: seq, At: now, Stage: spec.Key,
			Kind: "stage_recovered", Status: status, Detail: reason,
		})
		return StageLine{Outcome: stages.Outcome{
			Key: spec.Key, Status: status, FinishedAt: now,
			Reason: reason, MaterialFrom: spec.InputFrom,
		}}
	}
	for _, spec := range admission.Spec.Stages {
		line, recorded := lines[spec.Key]
		switch {
		case recorded && line.Outcome.Status.Terminal():
			// Finished with durable records: keep result, usage and output.
		case (recorded && line.Outcome.Status != stages.Pending) || started[spec.Key]:
			line = closeStage(spec, stages.Interrupted, "service stopped before stage finished")
		default:
			line = closeStage(spec, stages.Canceled, "service stopped before stage started")
		}
		states = append(states, line)
		outcomes = append(outcomes, line.Outcome)
	}

	status := stages.Result(outcomes)
	seq++
	events = append(events, Event{
		Seq: seq, At: now, Kind: "recovered", Status: status,
		Detail: "run closed from durable records after service restart",
	})

	receipt := Receipt{
		Version: Version, Admission: admission, Stages: states,
		Status: status, FinishedAt: now, PolicyVersion: admission.PolicyAtAdmission,
		Events: events,
	}
	for _, line := range states {
		receipt.Totals.Apply(line.Usage, line.Charge)
	}
	return receipt
}

type Header struct {
	ID            string            `json:"id"`
	Name          string            `json:"name"`
	Labels        map[string]string `json:"labels,omitempty"`
	Status        stages.Status     `json:"status"`
	AcceptedAt    time.Time         `json:"accepted_at"`
	FinishedAt    time.Time         `json:"finished_at"`
	PolicyVersion uint64            `json:"policy_version"`
	Stages        int               `json:"stages"`
	Totals        usage.Totals      `json:"totals"`
}

func (r Receipt) Header() Header {
	return Header{
		ID: r.Admission.ID, Name: r.Admission.Spec.Name, Labels: r.Admission.Spec.Labels,
		Status: r.Status, AcceptedAt: r.Admission.AcceptedAt, FinishedAt: r.FinishedAt,
		PolicyVersion: r.PolicyVersion, Stages: len(r.Stages), Totals: r.Totals,
	}
}

func (h Header) Matches(s stages.Selector) bool {
	return s.Match(stages.Spec{Name: h.Name, Labels: h.Labels})
}

type Filter struct {
	Where  stages.Selector
	From   time.Time
	Before time.Time
	Status stages.Status
}

func (f Filter) Match(h Header) bool {
	if f.Status != "" && h.Status != f.Status {
		return false
	}
	if !f.From.IsZero() && h.FinishedAt.Before(f.From) {
		return false
	}
	if !f.Before.IsZero() && !h.FinishedAt.Before(f.Before) {
		return false
	}
	return h.Matches(f.Where)
}
