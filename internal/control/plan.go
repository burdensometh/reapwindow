package control

import (
	"net/http"

	"reapwindow/internal/settlement"
	"reapwindow/internal/stages"
)

type Feasibility struct {
	Plan                  stages.Plan   `json:"plan"`
	ServiceParallel       int           `json:"service_parallel"`
	PreviewBytesPerStream int           `json:"preview_bytes_per_stream"`
	Warnings              []PlanWarning `json:"warnings"`
}

type PlanWarning struct {
	Stage string `json:"stage,omitempty"`
	Code  string `json:"code"`
	Value int    `json:"value"`
	Limit int    `json:"limit"`
}

func (e *Engine) preflight(w http.ResponseWriter, r *http.Request) error {
	spec, err := decodeBody[stages.Spec](w, r)
	if err != nil {
		return err
	}
	p, err := stages.PlanPipeline(spec, e.conf.PreviewBytes)
	if err != nil {
		return validationError{err}
	}
	result := Feasibility{
		Plan: p, ServiceParallel: e.conf.Parallel, PreviewBytesPerStream: e.conf.PreviewBytes,
		Warnings: make([]PlanWarning, 0),
	}
	if p.MaxProcessSlots > result.ServiceParallel {
		result.Warnings = append(result.Warnings, PlanWarning{
			Code: "shared_slots_below_requested_peak", Value: p.MaxProcessSlots, Limit: result.ServiceParallel,
		})
	}
	for _, stage := range p.Stages {
		if stage.DirectPacingMS >= stage.TimeoutMS {
			result.Warnings = append(result.Warnings, PlanWarning{
				Stage: stage.Key, Code: "pacing_reaches_timeout", Value: stage.DirectPacingMS, Limit: stage.TimeoutMS,
			})
		}
		streamBytes := max(stage.DirectStdoutBytes, stage.DirectStderrBytes)
		if streamBytes > result.PreviewBytesPerStream {
			result.Warnings = append(result.Warnings, PlanWarning{
				Stage: stage.Key, Code: "stream_exceeds_preview", Value: streamBytes, Limit: result.PreviewBytesPerStream,
			})
		}
	}
	return render(w, http.StatusOK, result)
}

func (e *Engine) compareReceipts(w http.ResponseWriter, r *http.Request) error {
	leftID := r.PathValue("id")
	rightID := r.URL.Query().Get("with")
	if rightID == "" {
		return invalid("with must identify a receipt")
	}
	left, err := e.ledger.Read(leftID)
	if err != nil {
		return err
	}
	if leftID == rightID {
		return render(w, http.StatusOK, settlement.Compare(left, left))
	}
	right, err := e.ledger.Read(rightID)
	if err != nil {
		return err
	}
	return render(w, http.StatusOK, settlement.Compare(left, right))
}
