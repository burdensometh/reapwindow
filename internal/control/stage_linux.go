package control

import (
	"fmt"
	"log"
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
		// A slot and the stop gate can become ready in the same wakeup; select
		// may choose either branch, so re-check under both gates before using
		// the slot. Releasing it here keeps the shared capacity honest.
		if j.ctx.Err() != nil || j.failFast() && j.schedulingStopped() {
			<-j.engine.slots
			if j.ctx.Err() != nil {
				result.reason = "canceled before worker started"
			} else {
				result.reason = canceledByFailure
			}
			return result
		}
		defer func() { <-j.engine.slots }()
	case <-j.ctx.Done():
		result.reason = "canceled before worker started"
		return result
	case <-j.stopGate:
		// Fail-fast stopped scheduling while this reserved stage was still
		// waiting for a shared execution slot: never launch its worker.
		result.reason = canceledByFailure
		return result
	}
	if j.ctx.Err() != nil {
		result.reason = "canceled before worker started"
		return result
	}
	// Authoritative check under the job lock: the scheduler may have marked
	// this reservation canceled while the goroutine was acquiring the slot.
	if !j.stillReserved(stage.Key) {
		if j.ctx.Err() != nil {
			result.reason = "run canceled"
		} else {
			result.reason = canceledByFailure
		}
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
	if err := j.markRunning(stage.Key, process, live); err != nil {
		// The reservation was canceled in the gap between launch and
		// MarkRunning. Terminate and reap the process group immediately so it
		// cannot keep consuming a shared slot; the graph already holds the
		// authoritative skipped outcome and will drop this result.
		waited := make(chan launch.Exit, 1)
		go func() { waited <- process.Wait() }()
		exit := terminate(process, waited)
		j.engine.reapedChildren.Add(1)
		live.observer.Close(exit)
		live.collector.Settle(drainGrace)
		if j.ctx.Err() != nil {
			result.reason = "run canceled"
		} else {
			result.reason = canceledByFailure
		}
		return result
	}

	exit, cause := j.await(stage, process)
	j.engine.reapedChildren.Add(1)
	result.usage = live.observer.Close(exit)
	j.markExited(stage.Key, exit)

	result.output = live.collector.Settle(drainGrace)
	artifact, err := j.engine.ledger.StoreArtifacts(j.admission.ID, stage.Key, result.output)
	if err != nil {
		result.status, result.reason = stages.Failed, fmt.Sprintf("archive output: %v", err)
		return result
	}
	result.artifact = artifact
	result.status, result.reason = disposition(exit, cause)
	return result
}

func (j *job) markRunning(key string, p *launch.Child, live *running) error {
	j.mu.Lock()
	defer j.mu.Unlock()

	if err := j.graph.MarkRunning(key, p.PID, p.Started); err != nil {
		return err
	}
	j.live[key] = live
	j.event(key, "process_started", stages.Running, "")
	return nil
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

func (j *job) await(stage stages.Stage, p *launch.Child) (launch.Exit, stopCause) {
	waited := make(chan launch.Exit, 1)
	go func() {
		waited <- p.Wait()
	}()

	timeout := time.Duration(stage.TimeoutMS) * time.Millisecond
	timer := time.NewTimer(timeout)
	defer timer.Stop()
	select {
	case exit := <-waited:
		return exit, stopCause{}
	case <-timer.C:
		cause := stopCause{stages.TimedOut, "stage timeout"}
		return terminate(p, waited), cause
	case <-j.ctx.Done():
		cause := stopCause{stages.Canceled, "run canceled"}
		return terminate(p, waited), cause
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
