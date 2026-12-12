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
	// FirstFailureStage identifies the earliest failed or timed-out stage
	// observed while the run was live. Empty until such a failure exists.
	FirstFailureStage string    `json:"first_failure_stage,omitempty"`
	FirstFailureAt    time.Time `json:"first_failure_at,omitempty"`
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
	// FirstFailureStage records which stage failed first even when several
	// parallel stages failed in the same window. It survives restart through
	// the durable checkpoint.
	FirstFailureStage string    `json:"first_failure_stage,omitempty"`
	FirstFailureAt    time.Time `json:"first_failure_at,omitempty"`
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

func Recovered(admission Admission, now time.Time) Receipt {
	states := make([]StageLine, 0, len(admission.Spec.Stages))
	for _, spec := range admission.Spec.Stages {
		states = append(states, StageLine{
			Outcome: stages.Outcome{
				Key: spec.Key, Status: stages.Interrupted, FinishedAt: now,
				Reason:       "service stopped before terminal receipt",
				MaterialFrom: spec.InputFrom,
			},
		})
	}
	return Receipt{
		Version: Version, Admission: admission, Stages: states,
		Status: stages.Interrupted, FinishedAt: now, PolicyVersion: admission.PolicyAtAdmission,
		Events: []Event{{Seq: 1, Kind: "recovered", At: now, Status: stages.Interrupted}},
	}
}

// RecoveredFromCheckpoint rebuilds a terminal receipt from the last durable
// checkpoint. Stage lines already settled before the stop keep their exit
// status, wait usage and retained output; stages that had not reached a
// terminal state are marked interrupted, with the reason they never finished.
// The original event order (and therefore the ordering of near-simultaneous
// parallel failures) is preserved and re-sequenced.
func RecoveredFromCheckpoint(admission Admission, p Checkpoint, now time.Time) Receipt {
	byKey := make(map[string]StageLine, len(p.Stages))
	for _, line := range p.Stages {
		byKey[line.Outcome.Key] = line
	}
	lines := make([]StageLine, 0, len(admission.Spec.Stages))
	var totals usage.Totals
	for _, spec := range admission.Spec.Stages {
		line, ok := byKey[spec.Key]
		if !ok || !line.Outcome.Status.Terminal() {
			line = StageLine{Outcome: stages.Outcome{
				Key: spec.Key, Status: stages.Interrupted, FinishedAt: now,
				Reason:       "service stopped before stage settled",
				MaterialFrom: spec.InputFrom,
			}}
		} else if line.Outcome.MaterialFrom == "" {
			line.Outcome.MaterialFrom = spec.InputFrom
		}
		lines = append(lines, line)
		totals.Apply(line.Usage, line.Charge)
	}

	events := make([]Event, 0, len(p.Events)+1)
	for _, event := range p.Events {
		event.Seq = uint64(len(events) + 1)
		events = append(events, event)
	}
	events = append(events, Event{
		Seq: uint64(len(events) + 1), At: now, Kind: "recovered",
		Status: stages.Interrupted,
		Detail: "service restarted; unsettled stages marked interrupted",
	})

	return Receipt{
		Version: Version, Admission: admission, Stages: lines,
		Status: stages.Result(outcomesOf(lines)), FinishedAt: now,
		PolicyVersion: admission.PolicyAtAdmission, Events: events, Totals: totals,
		FirstFailureStage: p.FirstFailureStage, FirstFailureAt: p.FirstFailureAt,
	}
}

func outcomesOf(lines []StageLine) []stages.Outcome {
	outcomes := make([]stages.Outcome, 0, len(lines))
	for _, line := range lines {
		outcomes = append(outcomes, line.Outcome)
	}
	return outcomes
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
