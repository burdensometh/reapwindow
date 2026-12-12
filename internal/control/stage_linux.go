package control

import (
	"fmt"
	"log"
	"sync"
	"syscall"
	"time"

	"reapwindow/internal/drain"
	"reapwindow/internal/launch"
	"reapwindow/internal/stages"
	"reapwindow/internal/usage"
)

func (j *job) runStage(stage stages.Stage, input []byte) {
	out := j.runReserved(stage, input)
	j.outcomes <- out
}

func (j *job) runReserved(stage stages.Stage, input []byte) stageResult {
	result := stageResult{key: stage.Key, status: stages.Canceled}
	select {
	case j.engine.slots <- struct{}{}:
	case <-j.ctx.Done():
		result.reason = "canceled before worker started"
		return result
	}
	var release sync.Once
	free := func() { release.Do(func() { <-j.engine.slots }) }
	defer free()
	if j.ctx.Err() != nil {
		result.reason = "canceled before worker started"
		return result
	}

	dir, err := j.engine.ledger.Workdir(j.admission.ID, stage.Key)
	if err != nil {
		result.status, result.reason = stages.Failed, err.Error()
		return result
	}
	process, err := launch.Start(j.engine.executable, dir, stage.Recipe, input)
	if err != nil {
		result.status, result.reason = stages.Failed, err.Error()
		return result
	}
	j.engine.startedChildren.Add(1)

	live := &running{
		observer:  usage.NewObserver(j.engine.proc, process.PID),
		collector: drain.Collect(process.Streams, j.engine.conf.PreviewBytes),
	}
	j.markRunning(stage.Key, process, live)

	exit, cause, deadline := j.await(stage, process)
	j.engine.reapedChildren.Add(1)
	// Timestamp the reap before any drain so bytes that arrive from an
	// inherited write end are attributed to the tail window.
	live.collector.MarkExit(exit.At)
	result.usage = live.observer.Close(exit)
	j.markExited(stage.Key, exit)

	// The direct process has been reaped and its actual exit time and code are
	// recorded. Release the shared execution slot before waiting for inherited
	// write ends so other runs can start while this stage drains.
	free()

	// Collect both streams through the stage's remaining time budget. A stream
	// that reaches EOF returns immediately; one whose writer outlives the
	// budget is closed and reported as partial rather than lost.
	grace := max(time.Until(deadline), drainGrace)
	result.output = live.collector.Settle(j.ctx, grace)
	artifact, err := j.engine.ledger.StoreArtifacts(j.admission.ID, stage.Key, result.output)
	if err != nil {
		result.status, result.reason = stages.Failed, fmt.Sprintf("archive output: %v", err)
		return result
	}
	result.artifact = artifact
	result.status, result.reason = disposition(exit, cause)
	return result
}

func (j *job) markRunning(key string, p *launch.Child, live *running) {
	j.mu.Lock()
	defer j.mu.Unlock()

	if err := j.graph.MarkRunning(key, p.PID, p.Started); err != nil {
		log.Printf("run %s: %v", j.admission.ID, err)
		return
	}
	j.live[key] = live
	j.event(key, "process_started", stages.Running, "")
}

func (j *job) markExited(key string, exit launch.Exit) {
	j.mu.Lock()
	defer j.mu.Unlock()

	if err := j.graph.MarkExit(key, exit); err != nil {
		log.Printf("run %s: %v", j.admission.ID, err)
		return
	}
	j.event(key, "process_reaped", stages.Exited, exit.Signal)
}

type stopCause struct {
	status stages.Status
	reason string
}

func disposition(exit launch.Exit, stop stopCause) (stages.Status, string) {
	if exit.WaitError != "" {
		return stages.Failed, exit.WaitError
	}
	if stop.status != "" {
		return stop.status, stop.reason
	}
	if exit.Signal != "" {
		return stages.Failed, "exit signal: " + exit.Signal
	}
	if exit.Code != 0 {
		return stages.Failed, fmt.Sprintf("exit %d", exit.Code)
	}
	return stages.Succeeded, ""
}

func (j *job) await(stage stages.Stage, p *launch.Child) (launch.Exit, stopCause, time.Time) {
	waited := make(chan launch.Exit, 1)
	go func() {
		waited <- p.Wait()
	}()

	timeout := time.Duration(stage.TimeoutMS) * time.Millisecond
	deadline := time.Now().Add(timeout)
	timer := time.NewTimer(timeout)
	defer timer.Stop()
	select {
	case exit := <-waited:
		return exit, stopCause{}, deadline
	case <-timer.C:
		cause := stopCause{stages.TimedOut, "stage timeout"}
		return terminate(p, waited), cause, deadline
	case <-j.ctx.Done():
		cause := stopCause{stages.Canceled, "run canceled"}
		return terminate(p, waited), cause, deadline
	}
}

func terminate(p *launch.Child, waited <-chan launch.Exit) launch.Exit {
	select {
	case exit := <-waited:
		return exit
	default:
	}
	if err := p.SignalGroup(syscall.SIGTERM); err != nil {
		log.Printf("term group %d: %v", p.PID, err)
	}

	timer := time.NewTimer(killGrace)
	defer timer.Stop()
	select {
	case exit := <-waited:
		return exit
	case <-timer.C:
		if err := p.SignalGroup(syscall.SIGKILL); err != nil {
			log.Printf("kill group %d: %v", p.PID, err)
		}
		return <-waited
	}
}
