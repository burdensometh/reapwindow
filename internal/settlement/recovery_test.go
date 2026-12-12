package settlement

import (
	"crypto/sha256"
	"encoding/hex"
	"os"
	"path/filepath"
	"testing"
	"time"

	"reapwindow/internal/drain"
	"reapwindow/internal/launch"
	"reapwindow/internal/stages"
	"reapwindow/internal/usage"
)

func recoveryAdmission(t *testing.T, id string, keys ...string) Admission {
	t.Helper()
	raw := stages.Spec{Name: "recovery", Stages: make([]stages.Stage, 0, len(keys))}
	for _, key := range keys {
		raw.Stages = append(raw.Stages, stages.Stage{Key: key, Recipe: launch.Recipe{Mode: launch.Emit}})
	}
	spec, err := stages.Normalize(raw)
	if err != nil {
		t.Fatal(err)
	}
	return Admission{
		Version: Version, ID: id, AcceptedAt: time.Now().UTC(),
		Spec: spec, InputHash: spec.Fingerprint(), PolicyAtAdmission: 1,
	}
}

func openLedger(t *testing.T) *Ledger {
	t.Helper()
	l, err := Open(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { l.Close() })
	return l
}

func TestRecoveredKeepsEvidenceAndSeparatesStages(t *testing.T) {
	l := openLedger(t)
	a := recoveryAdmission(t, "aaaaaaaaaaaaaaaaaaaaaaaa", "alpha", "beta", "gamma", "delta")
	if err := l.Admit(a); err != nil {
		t.Fatal(err)
	}

	// alpha finished with durable output, usage and charge.
	preview := []byte("alpha-output")
	sum := sha256.Sum256(preview)
	digest := hex.EncodeToString(sum[:])
	snapshot := drain.Snapshot{
		Stream: drain.Stdout, Bytes: int64(len(preview)), SHA256: digest,
		Preview: preview, EOF: true,
	}
	artifact, err := l.StoreArtifact(a.ID, "alpha", snapshot)
	if err != nil {
		t.Fatal(err)
	}
	finishedAt := time.Now().UTC().Add(-time.Minute)
	checkpoint := Checkpoint{
		Version: Version, ID: a.ID, At: finishedAt,
		Stages: []StageLine{
			{
				Outcome: stages.Outcome{
					Key: "alpha", Status: stages.Succeeded, PID: 410,
					StartedAt: finishedAt.Add(-time.Second), ExitedAt: finishedAt.Add(-time.Millisecond),
					FinishedAt: finishedAt, Exit: &launch.Exit{At: finishedAt.Add(-time.Millisecond)},
				},
				Usage:    usage.Reading{UserNS: 5000, CPUOrigin: "wait", Final: true},
				Charge:   usage.Charge{PolicyVersion: 1, Total: 9},
				Output:   drain.Pair{Stdout: snapshot},
				Artifact: ArtifactPair{Stdout: artifact},
			},
			{Outcome: stages.Outcome{Key: "beta", Status: stages.Running, PID: 411, StartedAt: finishedAt}},
			{Outcome: stages.Outcome{Key: "gamma", Status: stages.Pending}},
			{Outcome: stages.Outcome{Key: "delta", Status: stages.Pending}},
		},
		Events: []Event{
			{Seq: 1, At: finishedAt, Kind: "admitted"},
			{Seq: 2, At: finishedAt, Stage: "alpha", Kind: "stage_closed", Status: stages.Succeeded},
		},
	}
	if err := l.SaveProgress(checkpoint); err != nil {
		t.Fatal(err)
	}
	// delta began after the last checkpoint and left its workspace behind.
	if _, err := l.Workdir(a.ID, "delta"); err != nil {
		t.Fatal(err)
	}

	count, err := l.Recover()
	if err != nil {
		t.Fatal(err)
	}
	if count != 1 {
		t.Fatalf("expected one recovered run, got %d", count)
	}

	r, err := l.Read(a.ID)
	if err != nil {
		t.Fatal(err)
	}
	if r.Status != stages.Interrupted {
		t.Fatalf("run status = %s, want interrupted", r.Status)
	}
	if len(r.Stages) != 4 {
		t.Fatalf("expected 4 stage lines, got %d", len(r.Stages))
	}
	byKey := make(map[string]StageLine, len(r.Stages))
	for i, line := range r.Stages {
		if line.Outcome.Key != a.Spec.Stages[i].Key {
			t.Fatalf("stage %d out of spec order: %s", i, line.Outcome.Key)
		}
		byKey[line.Outcome.Key] = line
	}

	// The finished stage keeps its recorded result, usage and output.
	alpha := byKey["alpha"]
	if alpha.Outcome.Status != stages.Succeeded || !alpha.Outcome.FinishedAt.Equal(finishedAt) {
		t.Fatalf("completed stage outcome rewritten: %+v", alpha.Outcome)
	}
	if alpha.Usage.UserNS != 5000 || alpha.Charge.Total != 9 {
		t.Fatalf("completed stage lost usage or charge: %+v %+v", alpha.Usage, alpha.Charge)
	}
	if alpha.Artifact.Stdout.SHA256 != digest || string(alpha.Output.Stdout.Preview) != string(preview) {
		t.Fatalf("completed stage lost retained output: %+v", alpha.Artifact)
	}

	// Unfinished stages are separated by their provable state.
	if beta := byKey["beta"]; beta.Outcome.Status != stages.Interrupted || beta.Outcome.PID != 0 {
		t.Fatalf("in-flight stage not interrupted cleanly: %+v", beta.Outcome)
	}
	if gamma := byKey["gamma"]; gamma.Outcome.Status != stages.Canceled {
		t.Fatalf("unstarted stage not canceled: %+v", gamma.Outcome)
	}
	if delta := byKey["delta"]; delta.Outcome.Status != stages.Interrupted {
		t.Fatalf("workspace-started stage not interrupted: %+v", delta.Outcome)
	}

	// Recovered usage and charge roll into the run totals.
	if r.Totals.UserNS != 5000 || r.Totals.ChargedUnits != 9 || r.Totals.FinalReadings != 1 {
		t.Fatalf("totals lost recovered usage: %+v", r.Totals)
	}
	if err := r.Validate(); err != nil {
		t.Fatal(err)
	}
	last := r.Events[len(r.Events)-1]
	if last.Kind != "recovered" || last.Status != stages.Interrupted || last.Seq != uint64(len(r.Events)) {
		t.Fatalf("missing recovered closing event: %+v", last)
	}

	// Saved output is still readable from the original run.
	data, err := l.ReadArtifact(a.ID, "alpha", drain.Stdout, alpha.Artifact.Stdout)
	if err != nil {
		t.Fatal(err)
	}
	if string(data) != string(preview) {
		t.Fatalf("output changed across recovery: %q", data)
	}

	// Admission, checkpoint and scratch workspace are gone.
	if _, err := l.LoadProgress(a.ID); err == nil {
		t.Fatal("checkpoint survived recovery")
	}
	if _, err := os.Stat(filepath.Join(l.root, "work", a.ID)); !os.IsNotExist(err) {
		t.Fatal("workspace survived recovery")
	}
	if open, err := l.OpenAdmissions(); err != nil || len(open) != 0 {
		t.Fatalf("admission survived recovery: %v %v", open, err)
	}

	// Recovering again leaves the single closing record untouched.
	if count, err := l.Recover(); err != nil || count != 0 {
		t.Fatalf("second recovery: count=%d err=%v", count, err)
	}
	again, err := l.Read(a.ID)
	if err != nil {
		t.Fatal(err)
	}
	if !again.FinishedAt.Equal(r.FinishedAt) || again.Status != r.Status || len(again.Events) != len(r.Events) {
		t.Fatal("second recovery changed the closing record")
	}
}

func TestRecoveredWithoutEvidence(t *testing.T) {
	l := openLedger(t)
	a := recoveryAdmission(t, "bbbbbbbbbbbbbbbbbbbbbbbb", "one", "two")
	if err := l.Admit(a); err != nil {
		t.Fatal(err)
	}

	count, err := l.Recover()
	if err != nil {
		t.Fatal(err)
	}
	if count != 1 {
		t.Fatalf("expected one recovered run, got %d", count)
	}
	r, err := l.Read(a.ID)
	if err != nil {
		t.Fatal(err)
	}
	if r.Status != stages.Canceled {
		t.Fatalf("run status = %s, want canceled", r.Status)
	}
	for _, line := range r.Stages {
		if line.Outcome.Status != stages.Canceled {
			t.Fatalf("stage %s = %s, want canceled", line.Outcome.Key, line.Outcome.Status)
		}
	}
	if r.Totals != (usage.Totals{}) {
		t.Fatalf("run without evidence gained usage: %+v", r.Totals)
	}
	if err := r.Validate(); err != nil {
		t.Fatal(err)
	}
	if len(r.Events) != 3 || r.Events[2].Kind != "recovered" {
		t.Fatalf("unexpected closing events: %+v", r.Events)
	}
}

func TestRecoveredCompletedRun(t *testing.T) {
	l := openLedger(t)
	a := recoveryAdmission(t, "cccccccccccccccccccccccc", "solo")
	if err := l.Admit(a); err != nil {
		t.Fatal(err)
	}
	finishedAt := time.Now().UTC().Add(-time.Minute)
	checkpoint := Checkpoint{
		Version: Version, ID: a.ID, At: finishedAt,
		Stages: []StageLine{{
			Outcome: stages.Outcome{Key: "solo", Status: stages.Succeeded, FinishedAt: finishedAt},
			Usage:   usage.Reading{SystemNS: 700, CPUOrigin: "wait", Final: true},
			Charge:  usage.Charge{PolicyVersion: 1, Total: 3},
		}},
		Events: []Event{{Seq: 1, At: finishedAt, Kind: "admitted"}},
	}
	if err := l.SaveProgress(checkpoint); err != nil {
		t.Fatal(err)
	}

	if _, err := l.Recover(); err != nil {
		t.Fatal(err)
	}
	r, err := l.Read(a.ID)
	if err != nil {
		t.Fatal(err)
	}
	// Every stage finished with durable records, so the run closes succeeded.
	if r.Status != stages.Succeeded {
		t.Fatalf("run status = %s, want succeeded", r.Status)
	}
	if r.Stages[0].Outcome.Status != stages.Succeeded || r.Totals.SystemNS != 700 || r.Totals.ChargedUnits != 3 {
		t.Fatalf("completed run lost evidence: %+v %+v", r.Stages[0], r.Totals)
	}
	if err := r.Validate(); err != nil {
		t.Fatal(err)
	}
}
