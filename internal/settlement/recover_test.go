package settlement

import (
	"crypto/sha256"
	"encoding/hex"
	"testing"
	"time"

	"reapwindow/internal/drain"
	"reapwindow/internal/launch"
	"reapwindow/internal/stages"
	"reapwindow/internal/usage"
)

func crashSpec() stages.Spec {
	r := launch.Recipe{Mode: launch.Emit}
	return stages.Spec{
		Name: "crash-demo", Parallel: 2, FailureMode: "stop",
		Stages: []stages.Stage{
			{Key: "failed-first", Recipe: r, TimeoutMS: 300},
			{Key: "in-flight", Recipe: r, TimeoutMS: 300},
			{Key: "never-ran", Recipe: r, TimeoutMS: 300},
			{Key: "downstream", DependsOn: []string{"failed-first"}, Recipe: r, TimeoutMS: 300},
		},
	}
}

func crashAdmission(t *testing.T) Admission {
	t.Helper()
	spec, err := stages.Normalize(crashSpec())
	if err != nil {
		t.Fatal(err)
	}
	return Admission{
		Version: Version, ID: "0123456789abcdef01234567", AcceptedAt: time.Unix(100, 0).UTC(),
		Spec: spec, InputHash: spec.Fingerprint(), PolicyAtAdmission: 1,
	}
}

func TestRecoveredFromCheckpointKeepsSettledEvidence(t *testing.T) {
	admission := crashAdmission(t)
	now := time.Unix(300, 0).UTC()
	events := []Event{
		{Seq: 1, At: time.Unix(110, 0).UTC(), Kind: "admitted"},
		{Seq: 2, At: time.Unix(120, 0).UTC(), Stage: "failed-first", Kind: "stage_closed", Status: stages.Failed, Detail: "exit 7"},
		{Seq: 3, At: time.Unix(121, 0).UTC(), Stage: "never-ran", Kind: "stage_skipped", Status: stages.Canceled},
		{Seq: 4, At: time.Unix(122, 0).UTC(), Stage: "downstream", Kind: "predecessor_blocked", Status: stages.Blocked},
	}
	checkpoint := Checkpoint{
		Version: Version, ID: admission.ID, At: time.Unix(122, 0).UTC(), Events: events,
		FirstFailureStage: "failed-first", FirstFailureAt: time.Unix(120, 0).UTC(),
		Stages: []StageLine{
			{
				Outcome: stages.Outcome{
					Key: "failed-first", Status: stages.Failed, PID: 111,
					StartedAt: time.Unix(111, 0).UTC(), ExitedAt: time.Unix(119, 0).UTC(),
					FinishedAt: time.Unix(120, 0).UTC(), Reason: "exit 7",
					Exit: &launch.Exit{At: time.Unix(119, 0).UTC(), Code: 7, UserNS: 1234},
				},
				Usage:  usage.Reading{UserNS: 1234, CPUOrigin: "wait"},
				Charge: usage.Charge{PolicyVersion: 1, Total: 9},
				Output: drain.Pair{Stdout: drain.Snapshot{Stream: drain.Stdout, Bytes: 4, EOF: true, SHA256: "digest"}},
			},
			{
				Outcome: stages.Outcome{
					Key: "in-flight", Status: stages.Running, PID: 222,
					StartedAt: time.Unix(115, 0).UTC(),
				},
			},
			{
				Outcome: stages.Outcome{
					Key: "never-ran", Status: stages.Canceled, FinishedAt: time.Unix(121, 0).UTC(),
					Reason: "upstream stage failed: failed-first",
				},
			},
			{
				Outcome: stages.Outcome{
					Key: "downstream", Status: stages.Blocked, FinishedAt: time.Unix(122, 0).UTC(),
					BlockedBy: []string{"failed-first"}, Reason: "predecessor did not succeed",
				},
			},
		},
	}

	r := RecoveredFromCheckpoint(admission, checkpoint, now)
	if err := r.Validate(); err != nil {
		t.Fatalf("recovered receipt must validate: %v", err)
	}
	if r.Status != stages.Failed {
		t.Fatalf("overall status should remain failed, got %s", r.Status)
	}
	if r.FirstFailureStage != "failed-first" || r.FirstFailureAt.IsZero() {
		t.Fatalf("first failure provenance lost: %+v", r)
	}

	byKey := make(map[string]StageLine)
	for _, line := range r.Stages {
		byKey[line.Outcome.Key] = line
	}
	failed := byKey["failed-first"]
	if failed.Outcome.Exit == nil || failed.Outcome.Exit.Code != 7 ||
		failed.Usage.UserNS != 1234 || failed.Charge.Total != 9 ||
		failed.Output.Stdout.Bytes != 4 {
		t.Fatalf("settled exit, usage and output must survive: %+v", failed)
	}
	if interrupted := byKey["in-flight"].Outcome; interrupted.Status != stages.Interrupted ||
		interrupted.PID != 0 || interrupted.Reason == "" {
		t.Fatalf("unsettled running stage must be interrupted without stale pid: %+v", interrupted)
	}
	if skipped := byKey["never-ran"].Outcome; skipped.Status != stages.Canceled ||
		skipped.Reason != "upstream stage failed: failed-first" {
		t.Fatalf("skipped stage reason lost: %+v", skipped)
	}
	if blocked := byKey["downstream"].Outcome; blocked.Status != stages.Blocked ||
		len(blocked.BlockedBy) != 1 || blocked.BlockedBy[0] != "failed-first" {
		t.Fatalf("blocker chain lost: %+v", blocked)
	}

	// Event ordering is preserved and re-sequenced, with a recovery marker last.
	if len(r.Events) != len(events)+1 || r.Events[len(r.Events)-1].Kind != "recovered" {
		t.Fatalf("unexpected events: %+v", r.Events)
	}
	for i, event := range r.Events {
		if event.Seq != uint64(i)+1 {
			t.Fatalf("event %d has seq %d", i, event.Seq)
		}
	}
	if r.Events[1].Stage != "failed-first" || r.Events[1].Status != stages.Failed {
		t.Fatalf("parallel failure ordering lost: %+v", r.Events[1])
	}
	var totals usage.Totals
	for _, line := range r.Stages {
		totals.Apply(line.Usage, line.Charge)
	}
	if totals != r.Totals {
		t.Fatal("recovered totals must match the settled lines")
	}
}

func TestRecoveredWithoutCheckpointMarksEverythingInterrupted(t *testing.T) {
	admission := crashAdmission(t)
	r := Recovered(admission, time.Unix(400, 0).UTC())
	if err := r.Validate(); err != nil {
		t.Fatalf("baseline recovery must validate: %v", err)
	}
	for _, line := range r.Stages {
		if line.Outcome.Status != stages.Interrupted {
			t.Fatalf("stage %s should be interrupted: %s", line.Outcome.Key, line.Outcome.Status)
		}
	}
}

// TestLedgerRecoverUsesCheckpoint drives the real on-disk path: an admitted
// run writes a checkpoint and stream fragments, the ledger reopens, and
// Recover must publish a receipt that keeps the settled stage's evidence and
// first-failure provenance instead of marking every stage interrupted.
func TestLedgerRecoverUsesCheckpoint(t *testing.T) {
	root := t.TempDir()
	ledger, err := Open(root)
	if err != nil {
		t.Fatal(err)
	}
	admission := crashAdmission(t)
	if err := ledger.Admit(admission); err != nil {
		t.Fatal(err)
	}

	preview := []byte("abcd")
	digest := sha256.Sum256(preview)
	previewDigest := hex.EncodeToString(digest[:])
	pair := drain.Pair{
		Stdout: drain.Snapshot{Stream: drain.Stdout, Bytes: 4, EOF: true, SHA256: previewDigest, Preview: preview},
		Stderr: drain.Snapshot{Stream: drain.Stderr},
	}
	artifacts, err := ledger.StoreArtifacts(admission.ID, "failed-first", pair)
	if err != nil {
		t.Fatal(err)
	}
	checkpoint := Checkpoint{
		Version: Version, ID: admission.ID, At: time.Unix(122, 0).UTC(),
		FirstFailureStage: "failed-first", FirstFailureAt: time.Unix(120, 0).UTC(),
		Events: []Event{
			{Seq: 1, At: time.Unix(110, 0).UTC(), Kind: "admitted"},
			{Seq: 2, At: time.Unix(120, 0).UTC(), Stage: "failed-first", Kind: "stage_closed", Status: stages.Failed, Detail: "exit 7"},
		},
		Stages: []StageLine{
			{
				Outcome: stages.Outcome{
					Key: "failed-first", Status: stages.Failed, PID: 111,
					StartedAt: time.Unix(111, 0).UTC(), ExitedAt: time.Unix(119, 0).UTC(),
					FinishedAt: time.Unix(120, 0).UTC(), Reason: "exit 7",
					Exit: &launch.Exit{At: time.Unix(119, 0).UTC(), Code: 7},
				},
				Output:   pair,
				Artifact: artifacts,
			},
			{Outcome: stages.Outcome{Key: "in-flight", Status: stages.Running, PID: 222}},
			{Outcome: stages.Outcome{Key: "never-ran", Status: stages.Pending}},
			{Outcome: stages.Outcome{Key: "downstream", Status: stages.Pending}},
		},
	}
	if err := ledger.SaveProgress(checkpoint); err != nil {
		t.Fatal(err)
	}
	if err := ledger.Close(); err != nil {
		t.Fatal(err)
	}

	reopened, err := Open(root)
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	count, err := reopened.Recover()
	if err != nil || count != 1 {
		t.Fatalf("recover count=%d err=%v", count, err)
	}

	receipt, err := reopened.Read(admission.ID)
	if err != nil {
		t.Fatalf("recovered receipt must be readable and valid: %v", err)
	}
	if receipt.FirstFailureStage != "failed-first" {
		t.Fatalf("first failure provenance lost after reopen: %+v", receipt)
	}
	line, ok := receipt.Stage("failed-first")
	if !ok {
		t.Fatal("settled stage missing from recovered receipt")
	}
	if line.Outcome.Exit == nil || line.Outcome.Exit.Code != 7 {
		t.Fatalf("wait exit evidence lost: %+v", line.Outcome)
	}
	data, err := reopened.ReadArtifact(admission.ID, "failed-first", drain.Stdout, line.Artifact.Stdout)
	if err != nil || string(data) != "abcd" {
		t.Fatalf("retained stream must remain verifiable after restart: %q %v", data, err)
	}
	for _, key := range []string{"in-flight", "never-ran", "downstream"} {
		row, ok := receipt.Stage(key)
		if !ok || row.Outcome.Status != stages.Interrupted {
			t.Fatalf("stage %s must be interrupted, got %+v", key, row.Outcome)
		}
	}
	audit, err := reopened.Audit(admission.ID)
	if err != nil || !audit.OK {
		t.Fatalf("recovered receipt must pass audit: ok=%v err=%v findings=%+v", audit.OK, err, audit.Findings)
	}
	if reopened.Has(admission.ID) == false {
		t.Fatal("receipt index must expose the recovered run")
	}
	if left, err := reopened.OpenAdmissions(); err != nil || len(left) != 0 {
		t.Fatalf("admission must be cleared after recovery: %v %v", left, err)
	}
}
