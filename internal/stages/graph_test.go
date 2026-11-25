package stages

import (
	"slices"
	"testing"
	"time"

	"reapwindow/internal/launch"
)

func demo() Spec {
	r := launch.Recipe{Mode: launch.Emit}
	return Spec{Name: "graph", Stages: []Stage{
		{Key: "render", DependsOn: []string{"load"}, Recipe: r, TimeoutMS: 300},
		{Key: "load", Recipe: r, TimeoutMS: 250},
		{Key: "other", Recipe: r, TimeoutMS: 200},
	}}
}

func TestPlanAndFailurePropagation(t *testing.T) {
	raw := demo()
	p, err := PlanPipeline(raw, 128)
	if err != nil {
		t.Fatal(err)
	}
	if len(p.Layers) != 2 || !slices.Equal(p.Layers[0], []string{"load", "other"}) ||
		p.MaxConfiguredTimeoutMS != 550 || p.PreviewBudgetBytes != 768 {
		t.Fatalf("unexpected plan: %+v", p)
	}
	g := NewGraph(p.Spec)
	if err := g.Start("load", 0); err != nil {
		t.Fatal(err)
	}
	if err := g.Finish("load", Failed, "launch failed", time.Now()); err != nil {
		t.Fatal(err)
	}
	if changes := g.Propagate(time.Now()); len(changes) != 1 || changes[0].Key != "render" {
		t.Fatalf("expected blocked render, got %+v", changes)
	}
	if ready := g.Ready(10); len(ready) != 1 || ready[0].Key != "other" {
		t.Fatalf("unrelated branch should remain eligible: %+v", ready)
	}

	raw.Stages[1].DependsOn = []string{"render"}
	if _, err := Normalize(raw); err == nil {
		t.Fatal("cycle accepted")
	}
}

func TestTimelineUnionsRunningWindows(t *testing.T) {
	start := time.Unix(100, 0)
	at := func(seconds int) time.Time { return start.Add(time.Duration(seconds) * time.Second) }
	spec := demo()
	lines := []Outcome{
		{Key: "load", Status: Succeeded, StartedAt: at(1), ExitedAt: at(3), FinishedAt: at(4)},
		{Key: "other", Status: Succeeded, StartedAt: at(2), ExitedAt: at(5), FinishedAt: at(5)},
		{Key: "render", Status: Succeeded, StartedAt: at(4), ExitedAt: at(6), FinishedAt: at(6)},
	}
	timeline := BuildTimeline(spec, lines, start, at(6))
	if timeline.PeakProcesses != 2 || timeline.ProcessUnionNS != int64(5*time.Second) ||
		timeline.ProcessSumNS != int64(7*time.Second) || timeline.Intervals[0].ReadyWaitNS != 0 {
		t.Fatalf("unexpected timeline: %+v", timeline)
	}
}
