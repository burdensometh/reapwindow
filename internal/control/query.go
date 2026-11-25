package control

import (
	"cmp"
	"net/http"
	"slices"
	"time"

	"reapwindow/internal/settlement"
	"reapwindow/internal/stages"
)

func selector(r *http.Request) (stages.Selector, error) {
	q := r.URL.Query()
	s, err := stages.ParseSelector(q.Get("name"), q.Get("label"))
	if err != nil {
		return s, validationError{err}
	}
	return s, nil
}

func readFilter(r *http.Request) (settlement.Filter, error) {
	selected, err := selector(r)
	if err != nil {
		return settlement.Filter{}, err
	}
	q := r.URL.Query()
	f := settlement.Filter{Where: selected, Status: stages.Status(q.Get("status"))}
	if f.Status != "" && !f.Status.Terminal() {
		return settlement.Filter{}, invalid("status must be terminal")
	}
	f.From, err = readTime(q.Get("from"))
	if err != nil {
		return settlement.Filter{}, err
	}
	f.Before, err = readTime(q.Get("before"))
	if err != nil {
		return settlement.Filter{}, err
	}
	if !f.From.IsZero() && !f.Before.IsZero() && !f.From.Before(f.Before) {
		return settlement.Filter{}, invalid("from must precede before")
	}
	return f, nil
}

func readTime(s string) (time.Time, error) {
	if s == "" {
		return time.Time{}, nil
	}
	t, err := time.Parse(time.RFC3339Nano, s)
	if err != nil {
		return time.Time{}, invalid("time selector must be RFC3339")
	}
	return t, nil
}

func (e *Engine) listReceipts(w http.ResponseWriter, r *http.Request) error {
	filter, err := readFilter(r)
	if err != nil {
		return err
	}
	offset, err := boundedInt(r, "offset", 0, 0, 1_000_000)
	if err != nil {
		return err
	}
	limit, err := boundedInt(r, "limit", 25, 1, 200)
	if err != nil {
		return err
	}
	return render(w, http.StatusOK, e.ledger.List(filter, offset, limit))
}

type ActiveHeader struct {
	ID         string        `json:"id"`
	Name       string        `json:"name"`
	AcceptedAt time.Time     `json:"accepted_at"`
	Status     stages.Status `json:"status"`
	Durable    bool          `json:"durable"`
	PIDs       []int         `json:"pids"`
}

func (e *Engine) listRuns(w http.ResponseWriter, r *http.Request) error {
	where, err := selector(r)
	if err != nil {
		return err
	}
	var list = make([]ActiveHeader, 0)
	for _, j := range e.jobs() {
		if !where.Match(j.admission.Spec) {
			continue
		}
		list = append(list, j.header())
	}
	slices.SortFunc(list, func(a, b ActiveHeader) int {
		if order := b.AcceptedAt.Compare(a.AcceptedAt); order != 0 {
			return order
		}
		return cmp.Compare(b.ID, a.ID)
	})
	return render(w, http.StatusOK, list)
}

func (j *job) header() ActiveHeader {
	j.mu.Lock()
	defer j.mu.Unlock()
	head := ActiveHeader{
		ID: j.admission.ID, Name: j.admission.Spec.Name,
		AcceptedAt: j.admission.AcceptedAt,
		Status:     stages.Running,
		PIDs:       make([]int, 0, len(j.live)),
	}
	for _, out := range j.graph.Outcomes() {
		if out.Status == stages.Running {
			head.PIDs = append(head.PIDs, out.PID)
		}
	}
	if j.terminal != nil {
		head.Status = j.terminal.Status
		head.Durable = true
	}
	return head
}

type Balance struct {
	Scope    string             `json:"scope"`
	AsOf     time.Time          `json:"as_of"`
	Live     settlement.Summary `json:"live"`
	History  settlement.Summary `json:"history"`
	Combined settlement.Summary `json:"combined"`
}

func (e *Engine) balance(w http.ResponseWriter, r *http.Request) error {
	filter, err := readFilter(r)
	if err != nil {
		return err
	}

	scope := r.URL.Query().Get("scope")
	if scope == "" {
		scope = "all"
	}
	if scope != "all" && scope != "live" && scope != "history" {
		return invalid("scope must be all, live or history")
	}
	result := Balance{Scope: scope, AsOf: time.Now().UTC()}
	if scope != "live" {
		result.History = e.ledger.Summarize(filter)
	}
	if scope != "history" {
		for _, j := range e.jobs() {
			if !filter.Where.Match(j.admission.Spec) {
				continue
			}
			view := j.view()
			head := settlement.Header{
				ID: j.admission.ID, Name: j.admission.Spec.Name, Labels: j.admission.Spec.Labels,
				Status: view.Status, AcceptedAt: j.admission.AcceptedAt,
				Stages: len(view.Stages), Totals: view.Totals,
			}
			if view.FinishedAt != nil {
				head.FinishedAt = *view.FinishedAt
			}
			if filter.Match(head) {
				result.Live.Apply(head)
			}
		}
	}
	result.Combined = result.History
	result.Combined.Totals.Merge(result.Live.Totals)
	result.Combined.Runs += result.Live.Runs
	result.Combined.Stages += result.Live.Stages
	result.Combined.Successful += result.Live.Successful
	return render(w, http.StatusOK, result)
}
