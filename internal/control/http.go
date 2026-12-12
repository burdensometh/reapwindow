package control

import (
	"encoding/json"
	"errors"
	"io"
	"log"
	"net/http"
	"os"
	"strconv"
	"strings"

	"reapwindow/internal/settlement"
	"reapwindow/internal/stages"
	"reapwindow/internal/usage"
)

const requestLimit = 256 * 1024

type handlerFunc func(http.ResponseWriter, *http.Request) error

func (e *Engine) Handler() http.Handler {
	mux := http.NewServeMux()
	add := func(path string, h handlerFunc) {
		mux.HandleFunc(path, func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Cache-Control", "no-store")
			if err := h(w, r); err != nil {
				renderError(w, err)
			}
		})
	}

	add("GET /healthz", e.health)
	add("GET /v1/stats", e.readStats)
	add("GET /v1/policy", e.readPolicy)
	add("PUT /v1/policy", e.changePolicy)
	add("POST /v1/runs", e.submit)
	add("POST /v1/plan", e.preflight)
	add("GET /v1/runs", e.listRuns)
	add("GET /v1/runs/{id}", e.runDetail)
	add("POST /v1/runs/{id}/cancel", e.cancelRun)
	add("POST /v1/runs/{id}/sample", e.sampleRun)
	add("GET /v1/runs/{id}/events", e.runEvents)
	add("GET /v1/runs/{id}/checkpoint", e.runCheckpoint)
	add("GET /v1/runs/{id}/output/{stage}/{stream}", e.runOutput)
	add("GET /v1/receipts", e.listReceipts)
	add("GET /v1/receipts/{id}", e.readReceipt)
	add("GET /v1/receipts/{id}/compare", e.compareReceipts)
	add("GET /v1/balance", e.balance)
	e.inspectRoutes(add)
	e.ledgerRoutes(add)
	return mux
}

func (e *Engine) health(w http.ResponseWriter, r *http.Request) error {
	type health struct {
		Service string `json:"service"`
		Version int    `json:"ledger_version"`
	}
	return render(w, http.StatusOK, health{"reapwindow", settlement.Version})
}

func (e *Engine) readStats(w http.ResponseWriter, r *http.Request) error {
	return render(w, http.StatusOK, e.stats())
}

func (e *Engine) readPolicy(w http.ResponseWriter, r *http.Request) error {
	type policyView struct {
		Current usage.Policy   `json:"current"`
		History []usage.Policy `json:"history"`
	}
	history := e.policies.History()
	return render(w, http.StatusOK, policyView{history[len(history)-1], history})
}

func (e *Engine) changePolicy(w http.ResponseWriter, r *http.Request) error {
	rates, err := decodeBody[usage.Rates](w, r)
	if err != nil {
		return err
	}
	if err := rates.Validate(); err != nil {
		return validationError{err}
	}
	p, err := e.policies.Change(rates, e.ledger.SavePolicy)
	if err != nil {
		return err
	}
	return render(w, http.StatusOK, p)
}

func (e *Engine) submit(w http.ResponseWriter, r *http.Request) error {
	spec, err := decodeBody[stages.Spec](w, r)
	if err != nil {
		return err
	}
	a, err := e.Submit(spec)
	if err != nil {
		return err
	}
	w.Header().Set("Location", "/v1/runs/"+a.ID)
	return render(w, http.StatusAccepted, a)
}

func (e *Engine) viewByID(id string) (View, error) {
	if !settlement.ValidID(id) {
		return View{}, errNotFound()
	}
	if j := e.lookup(id); j != nil {
		return j.view(), nil
	}
	r, err := e.ledger.Read(id)
	if err != nil {
		return View{}, err
	}
	return e.finalView(r), nil
}

func (e *Engine) runDetail(w http.ResponseWriter, r *http.Request) error {
	view, err := e.viewByID(r.PathValue("id"))
	if err != nil {
		return err
	}
	return render(w, http.StatusOK, view)
}

func (e *Engine) cancelRun(w http.ResponseWriter, r *http.Request) error {
	view, err := e.Cancel(r.PathValue("id"))
	if err != nil {
		return err
	}
	return render(w, http.StatusAccepted, view)
}

func (e *Engine) sampleRun(w http.ResponseWriter, r *http.Request) error {
	id := r.PathValue("id")
	if !settlement.ValidID(id) || e.lookup(id) == nil && !e.ledger.Has(id) {
		return errNotFound()
	}
	sweep := e.sample(true)
	view, err := e.viewByID(id)
	if err != nil {
		return err
	}
	type sampled struct {
		Sweep usage.Sweep `json:"sweep"`
		Run   View        `json:"run"`
	}
	return render(w, http.StatusOK, sampled{sweep, view})
}

func (e *Engine) runCheckpoint(w http.ResponseWriter, r *http.Request) error {
	p, err := e.ledger.LoadProgress(r.PathValue("id"))
	if err != nil {
		return err
	}
	return render(w, http.StatusOK, p)
}

func (e *Engine) readReceipt(w http.ResponseWriter, r *http.Request) error {
	receipt, err := e.ledger.Read(r.PathValue("id"))
	if err != nil {
		return err
	}
	return render(w, http.StatusOK, receipt)
}

func decodeBody[T any](w http.ResponseWriter, r *http.Request) (T, error) {
	var v T
	if contentType := r.Header.Get("Content-Type"); contentType != "" && strings.TrimSpace(strings.SplitN(contentType, ";", 2)[0]) != "application/json" {
		return v, invalid("expected application/json")
	}
	reader := json.NewDecoder(http.MaxBytesReader(w, r.Body, requestLimit))
	reader.DisallowUnknownFields()
	if err := reader.Decode(&v); err != nil {
		return v, invalid("invalid JSON request: %v", err)
	}
	var extra any
	if reader.Decode(&extra) != io.EOF {
		return v, invalid("expected a single JSON value")
	}
	return v, nil
}

func render(w http.ResponseWriter, status int, value any) error {
	data, err := json.Marshal(value)
	if err != nil {
		return err
	}
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(status)
	if _, err := w.Write(append(data, '\n')); err != nil {
		log.Printf("response write: %v", err)
	}
	return nil
}

func errNotFound() error {
	return os.ErrNotExist
}

func renderError(w http.ResponseWriter, err error) {
	status, detail := http.StatusInternalServerError, "internal service failure"
	var invalid validationError
	switch {
	case errors.As(err, &invalid):
		status, detail = http.StatusBadRequest, invalid.Error()
	case errors.Is(err, os.ErrNotExist):
		status, detail = http.StatusNotFound, "requested state does not exist"
	case errors.Is(err, ErrTerminal):
		status, detail = http.StatusConflict, ErrTerminal.Error()
	case errors.Is(err, ErrBusy):
		status, detail = http.StatusTooManyRequests, ErrBusy.Error()
	case errors.Is(err, ErrClosing):
		status, detail = http.StatusServiceUnavailable, ErrClosing.Error()
	default:
		log.Printf("request failed: %v", err)
	}
	response := struct {
		Error string `json:"error"`
	}{detail}
	_ = render(w, status, response)
}

func boundedInt(r *http.Request, key string, fallback, low, high int) (int, error) {
	s := r.URL.Query().Get(key)
	if s == "" {
		return fallback, nil
	}
	n, err := strconv.Atoi(s)
	if err != nil || n < low || n > high {
		return 0, invalid("%s must be between %d and %d", key, low, high)
	}
	return n, nil
}
