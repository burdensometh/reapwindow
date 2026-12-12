package control

import (
	"errors"
	"net/http"
	"os"
	"strconv"
	"time"

	"reapwindow/internal/drain"
	"reapwindow/internal/settlement"
	"reapwindow/internal/stages"
	"reapwindow/internal/usage"
)

func (e *Engine) inspectRoutes(add func(string, handlerFunc)) {
	add("GET /v1/runs/{id}/processes", e.runProcesses)
	add("GET /v1/runs/{id}/timeline", e.runTimeline)
	add("GET /v1/runs/{id}/meter", e.explainMeter)
	add("GET /v1/runs/{id}/quote", e.quote)
	add("GET /v1/receipts/{id}/audit", e.auditReceipt)
	add("GET /v1/rollup", e.rollup)
	add("GET /v1/ledger", e.ledgerStats)
	add("GET /v1/ledger/inflight/{id}", e.inflight)
}

type ProcessGroup struct {
	Stage                 string         `json:"stage"`
	Expected              usage.Identity `json:"expected"`
	Group                 usage.Group    `json:"group"`
	LeaderIdentityMatched bool           `json:"leader_identity_matched"`
}

type ProcessView struct {
	ID           string         `json:"id"`
	At           time.Time      `json:"at"`
	Groups       []ProcessGroup `json:"groups"`
	Visited      int            `json:"visited"`
	Disappeared  int            `json:"disappeared"`
	Denied       int            `json:"denied"`
	Inaccessible int            `json:"unreadable"`
}

func (e *Engine) runProcesses(w http.ResponseWriter, r *http.Request) error {
	view, err := e.viewByID(r.PathValue("id"))
	if err != nil {
		return err
	}
	live := make(map[int]settlement.StageLine)
	roots := make([]int, 0, len(view.Stages))
	if !view.Durable {
		for _, row := range view.Stages {
			if row.Outcome.Status == stages.Running || row.Outcome.Status == stages.Exited {
				pid := row.Outcome.PID
				roots = append(roots, pid)
				live[pid] = row
			}
		}
	}
	snapshot, err := e.proc.SurveyGroups(roots)
	if err != nil {
		return err
	}
	out := ProcessView{
		ID: view.Admission.ID, At: snapshot.At, Visited: snapshot.Visited,
		Disappeared: snapshot.Disappeared, Denied: snapshot.Denied, Inaccessible: snapshot.Unreadable,
		Groups: make([]ProcessGroup, 0, len(roots)),
	}
	for _, group := range snapshot.Groups {
		row := live[group.ID]
		identity := row.Usage.Identity
		out.Groups = append(out.Groups, ProcessGroup{
			Stage: row.Outcome.Key, Expected: identity, Group: group,
			LeaderIdentityMatched: matchesLeader(identity, group),
		})
	}
	return render(w, http.StatusOK, out)
}

func matchesLeader(expected usage.Identity, group usage.Group) bool {
	if expected.StartTicks == 0 {
		return false
	}
	for _, member := range group.Members {
		if member.Identity.PID == expected.PID && member.Identity.StartTicks == expected.StartTicks {
			return true
		}
	}
	return false
}

func (e *Engine) runTimeline(w http.ResponseWriter, r *http.Request) error {
	state, err := e.viewByID(r.PathValue("id"))
	if err != nil {
		return err
	}
	asOf := time.Now().UTC()
	if state.FinishedAt != nil {
		asOf = *state.FinishedAt
	}
	outcomes := make([]stages.Outcome, 0, len(state.Stages))
	for _, line := range state.Stages {
		outcomes = append(outcomes, line.Outcome)
	}
	return render(w, http.StatusOK, stages.BuildTimeline(state.Admission.Spec, outcomes, state.Admission.AcceptedAt, asOf))
}

type StreamMeter struct {
	Name       drain.Stream `json:"name"`
	Bytes      int64        `json:"bytes"`
	EOF        bool         `json:"eof"`
	Digest     string       `json:"sha256"`
	LastByteAt *time.Time   `json:"last_byte_at,omitempty"`
	ClosedAt   *time.Time   `json:"closed_at,omitempty"`
}

func streamMeter(s drain.Snapshot) StreamMeter {
	m := StreamMeter{Name: s.Stream, Bytes: s.Bytes, EOF: s.EOF, Digest: s.SHA256}
	if !s.LastByteAt.IsZero() {
		m.LastByteAt = &s.LastByteAt
	}
	if !s.ClosedAt.IsZero() {
		m.ClosedAt = &s.ClosedAt
	}
	return m
}

type MeterRow struct {
	Stage     string        `json:"stage"`
	State     stages.Status `json:"state"`
	Usage     usage.IOState `json:"io"`
	CPUOrigin string        `json:"cpu_origin"`
	UserNS    uint64        `json:"user_ns"`
	SystemNS  uint64        `json:"system_ns"`
	Stdout    StreamMeter   `json:"stdout"`
	Stderr    StreamMeter   `json:"stderr"`
	Charge    usage.Charge  `json:"charge"`
}

func (e *Engine) explainMeter(w http.ResponseWriter, r *http.Request) error {
	state, err := e.viewByID(r.PathValue("id"))
	if err != nil {
		return err
	}
	type meter struct {
		ID      string       `json:"id"`
		Durable bool         `json:"durable"`
		Stages  []MeterRow   `json:"stages"`
		Totals  usage.Totals `json:"totals"`
	}
	report := meter{
		ID: state.Admission.ID, Durable: state.Durable, Totals: state.Totals,
		Stages: make([]MeterRow, 0, len(state.Stages)),
	}
	for _, line := range state.Stages {
		report.Stages = append(report.Stages, MeterRow{
			Stage: line.Outcome.Key, State: line.Outcome.Status,
			Usage: line.Usage.ExplainIO(), CPUOrigin: line.Usage.CPUOrigin,
			UserNS: line.Usage.UserNS, SystemNS: line.Usage.SystemNS,
			Stdout: streamMeter(line.Output.Stdout), Stderr: streamMeter(line.Output.Stderr),
			Charge: line.Charge,
		})
	}
	return render(w, http.StatusOK, report)
}

type StageQuote struct {
	Stage   string       `json:"stage"`
	Applied usage.Charge `json:"applied"`
	Quoted  usage.Charge `json:"quoted"`
}

type Quote struct {
	ID      string       `json:"id"`
	Policy  usage.Policy `json:"policy"`
	Durable bool         `json:"durable"`
	// Complete is false when any stage has an unobserved component; the
	// quote then reports units for what it can compute, not a settled total.
	Complete bool         `json:"complete"`
	Stages   []StageQuote `json:"stages"`
	Totals   usage.Totals `json:"totals"`
}

func (e *Engine) quote(w http.ResponseWriter, r *http.Request) error {
	state, err := e.viewByID(r.PathValue("id"))
	if err != nil {
		return err
	}
	history := e.policies.History()
	v := r.URL.Query().Get("version")
	version := uint64(len(history))
	if v != "" {
		version, err = strconv.ParseUint(v, 10, 64)
		if err != nil || version < 1 || version > uint64(len(history)) {
			return invalid("unknown policy version")
		}
	}

	p := history[version-1]
	q := Quote{ID: state.Admission.ID, Policy: p, Durable: state.Durable, Stages: make([]StageQuote, 0)}
	for _, line := range state.Stages {
		if line.Outcome.PID == 0 {
			continue
		}
		price := p.Price(line.Usage)
		q.Stages = append(q.Stages, StageQuote{line.Outcome.Key, line.Charge, price})
		q.Totals.Apply(line.Usage, price)
	}
	q.Complete = q.Totals.Complete
	return render(w, http.StatusOK, q)
}

func (e *Engine) auditReceipt(w http.ResponseWriter, r *http.Request) error {
	audit, err := e.ledger.Audit(r.PathValue("id"))
	if err != nil {
		return err
	}
	return render(w, http.StatusOK, audit)
}

func (e *Engine) rollup(w http.ResponseWriter, r *http.Request) error {
	filter, err := readFilter(r)
	if err != nil {
		return err
	}
	query := r.URL.Query()
	spec := settlement.RollupSpec{Dimension: settlement.Dimension(query.Get("group")), Label: query.Get("group_label")}
	if spec.Dimension == "" {
		spec.Dimension = settlement.ByName
	}
	if err := spec.Validate(); err != nil {
		return validationError{err}
	}
	return render(w, http.StatusOK, e.ledger.Rollup(filter, spec))
}

func (e *Engine) ledgerStats(w http.ResponseWriter, r *http.Request) error {
	return render(w, http.StatusOK, e.ledger.Stats())
}

func (e *Engine) inflight(w http.ResponseWriter, r *http.Request) error {
	id := r.PathValue("id")
	j := e.lookup(id)
	if j == nil || e.ledger.Has(id) {
		return errNotFound()
	}

	result := struct {
		Admission  settlement.Admission   `json:"admission"`
		Checkpoint *settlement.Checkpoint `json:"checkpoint,omitempty"`
	}{Admission: j.admission}
	p, err := e.ledger.LoadProgress(id)
	if err == nil {
		result.Checkpoint = &p
	} else if !errors.Is(err, os.ErrNotExist) {
		return err
	}
	return render(w, http.StatusOK, result)
}
