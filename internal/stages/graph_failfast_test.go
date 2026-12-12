package stages

import (
	"slices"
	"testing"
	"time"

	"reapwindow/internal/launch"
)

func failFastSpec() Spec {
	r := launch.Recipe{Mode: launch.Emit}
	return Spec{
		Name: "stop-graph", Parallel: 1, FailureMode: "stop",
		Stages: []Stage{
			{Key: "failed-first", Recipe: r, TimeoutMS: 300},
			{Key: "independent", Recipe: r, TimeoutMS: 300},
			{Key: "reserved-waiting", Recipe: r, TimeoutMS: 300},
			{Key: "downstream", DependsOn: []string{"failed-first"}, Recipe: r, TimeoutMS: 300},
			{Key: "grandchild", DependsOn: []string{"downstream"}, Recipe: r, TimeoutMS: 300},
			{Key: "after-independent", DependsOn: []string{"independent"}, Recipe: r, TimeoutMS: 300},
		},
	}
}

func TestCancelPendingStopsReservedAndPending(t *testing.T) {
	g := NewGraph(failFastSpec())
	now := time.Unix(1000, 0)

	if err := g.Start("failed-first", 0); err != nil {
		t.Fatal(err)
	}
	if err := g.Finish("failed-first", Failed, "exit 7", now); err != nil {
		t.Fatal(err)
	}
	// A reserved stage has not launched its worker yet.
	if err := g.Start("reserved-waiting", 0); err != nil {
		t.Fatal(err)
	}

	changes := g.Propagate(now.Add(time.Second))
	got := make(map[string]Status)
	for _, change := range changes {
		got[change.Key] = change.To
	}
	if got["downstream"] != Blocked || got["grandchild"] != Blocked {
		t.Fatalf("dependency chain should be blocked: %+v", got)
	}

	changes = g.CancelPending("failure mode stopped scheduling", now.Add(2*time.Second))
	canceled := make(map[string]bool)
	for _, change := range changes {
		if change.To != Canceled {
			t.Fatalf("unexpected transition target %s", change.To)
		}
		canceled[change.Key] = true
	}
	// Both the still-pending independent stage and the reserved, unlaunched
	// stage must stop; terminal and running nodes must be untouched.
	for _, key := range []string{"independent", "reserved-waiting", "after-independent"} {
		if !canceled[key] {
			t.Fatalf("stage %s was not canceled: %+v", key, canceled)
		}
	}
	for _, key := range []string{"failed-first", "downstream", "grandchild"} {
		if canceled[key] {
			t.Fatalf("terminal stage %s must not be re-canceled", key)
		}
	}

	state, _ := g.State("reserved-waiting")
	if state.Status != Canceled || state.PID != 0 || state.Reason == "" {
		t.Fatalf("reserved stage should be canceled without a pid, got %+v", state)
	}
	if !g.Done() {
		t.Fatal("every stage should now be terminal")
	}
}

func TestBlockerChainsReachTheFailedStage(t *testing.T) {
	g := NewGraph(failFastSpec())
	now := time.Unix(1000, 0)
	must := func(err error) {
		if err != nil {
			t.Fatal(err)
		}
	}
	must(g.Start("failed-first", 0))
	must(g.Finish("failed-first", Failed, "exit 7", now))
	g.Propagate(now)
	must(g.Start("independent", 0))
	must(g.MarkRunning("independent", 4242, now))
	g.CancelPending("failure mode stopped scheduling", now.Add(time.Second))

	down, _ := g.State("downstream")
	if !slices.Equal(down.BlockedBy, []string{"failed-first"}) {
		t.Fatalf("downstream must point at its blocker: %+v", down.BlockedBy)
	}
	grand, _ := g.State("grandchild")
	if !slices.Equal(grand.BlockedBy, []string{"downstream"}) {
		t.Fatalf("grandchild must point at downstream: %+v", grand.BlockedBy)
	}
	if roots := g.FailureRoots("grandchild"); !slices.Equal(roots, []string{"failed-first"}) {
		t.Fatalf("failure roots must trace back to failed-first: %v", roots)
	}
	if roots := g.FailureRoots("after-independent"); len(roots) != 0 {
		t.Fatalf("policy-canceled branch has no failed root: %v", roots)
	}

	// SetOutcome only edits explanatory fields, never the state machine status.
	grand.Reason = "upstream stage failed: failed-first"
	if !g.SetOutcome(grand) {
		t.Fatal("SetOutcome rejected known stage")
	}
	stored, _ := g.State("grandchild")
	if stored.Status != Blocked || stored.Reason == "" {
		t.Fatalf("SetOutcome changed status or dropped reason: %+v", stored)
	}
}

func TestFirstFailureOrderingSurvivesParallelFailures(t *testing.T) {
	r := launch.Recipe{Mode: launch.Emit}
	spec := Spec{
		Name: "parallel-failures", Parallel: 2, FailureMode: "stop",
		Stages: []Stage{
			{Key: "fail-a", Recipe: r, TimeoutMS: 300},
			{Key: "fail-b", Recipe: r, TimeoutMS: 300},
		},
	}
	g := NewGraph(spec)
	base := time.Unix(2000, 0)
	for _, key := range []string{"fail-a", "fail-b"} {
		if err := g.Start(key, 0); err != nil {
			t.Fatal(err)
		}
		if err := g.MarkRunning(key, 5000+len(key), base); err != nil {
			t.Fatal(err)
		}
		if err := g.MarkExit(key, launch.Exit{At: base.Add(time.Second), Code: -1}); err != nil {
			t.Fatal(err)
		}
	}
	// Completion order, not spec order or wall-clock ties, decides first failure.
	if err := g.Finish("fail-b", Failed, "exit 8", base); err != nil {
		t.Fatal(err)
	}
	if err := g.Finish("fail-a", TimedOut, "stage timeout", base.Add(time.Millisecond)); err != nil {
		t.Fatal(err)
	}
	out := g.Outcomes()
	if Result(out) != Failed {
		t.Fatalf("run result must be failed, got %s", Result(out))
	}
	b, _ := g.State("fail-b")
	a, _ := g.State("fail-a")
	if !b.FinishedAt.Before(a.FinishedAt) {
		t.Fatalf("finish ordering lost: %s vs %s", b.FinishedAt, a.FinishedAt)
	}
}
