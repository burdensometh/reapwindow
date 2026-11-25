package control

import (
	"encoding/json"
	"log"
	"net/http"
	"strconv"
	"time"

	"reapwindow/internal/settlement"
)

func (e *Engine) ledgerRoutes(add func(string, handlerFunc)) {
	add("GET /v1/ledger/storage", e.storage)
	add("GET /v1/ledger/export", e.export)
	add("GET /v1/receipts/{id}/evidence", e.receiptEvidence)
}

func (e *Engine) receiptEvidence(w http.ResponseWriter, r *http.Request) error {
	result, err := e.ledger.ReceiptEvidence(r.PathValue("id"))
	if err != nil {
		return err
	}
	return render(w, http.StatusOK, result)
}

func (e *Engine) storage(w http.ResponseWriter, r *http.Request) error {
	budget, err := boundedInt(r, "entries", 2000, 1, 20000)
	if err != nil {
		return err
	}
	report, err := e.ledger.Measure(r.Context(), budget)
	if err != nil {
		return err
	}
	return render(w, http.StatusOK, report)
}

func (e *Engine) export(w http.ResponseWriter, r *http.Request) error {
	filter, err := readFilter(r)
	if err != nil {
		return err
	}
	limit, err := boundedInt(r, "limit", 200, 1, 1000)
	if err != nil {
		return err
	}
	headers, cut := e.ledger.ExportHeaders(filter, limit)
	w.Header().Set("Content-Type", "application/x-ndjson")
	w.Header().Set("X-ReapWindow-Rows", strconv.Itoa(len(headers)))
	w.Header().Set("X-ReapWindow-Truncated", strconv.FormatBool(cut))
	w.WriteHeader(http.StatusOK)

	enc := json.NewEncoder(w)
	for _, head := range headers {
		if r.Context().Err() != nil {
			break
		}
		if err := enc.Encode(head); err != nil {
			log.Printf("export response: %v", err)
			break
		}
	}
	return nil
}

type EventPage struct {
	After  int                `json:"after"`
	Last   uint64             `json:"last"`
	Items  []settlement.Event `json:"items"`
	Closed bool               `json:"closed"`
}

func (e *Engine) runEvents(w http.ResponseWriter, r *http.Request) error {
	id := r.PathValue("id")
	after, err := boundedInt(r, "after", 0, 0, 1_000_000)
	if err != nil {
		return err
	}
	wait, err := boundedInt(r, "wait_ms", 0, 0, 4000)
	if err != nil {
		return err
	}

	if j := e.lookup(id); j != nil {
		page, updated := j.eventsAfter(after)
		if len(page.Items) == 0 && !page.Closed && wait > 0 {
			timer := time.NewTimer(time.Duration(wait) * time.Millisecond)
			defer timer.Stop()
			select {
			case <-timer.C:
			case <-updated:
			case <-r.Context().Done():
				return nil
			}
			page, _ = j.eventsAfter(after)
		}
		return render(w, http.StatusOK, page)
	}

	receipt, err := e.ledger.Read(id)
	if err != nil {
		return err
	}
	return render(w, http.StatusOK, eventPage(receipt.Events, after, true))
}

func eventPage(events []settlement.Event, after int, closed bool) EventPage {
	items := events[min(after, len(events)):]
	if len(items) == 0 {
		items = []settlement.Event{}
	}
	return EventPage{After: after, Last: uint64(len(events)), Items: items, Closed: closed}
}

func (j *job) eventsAfter(after int) (EventPage, <-chan struct{}) {
	j.mu.Lock()
	defer j.mu.Unlock()
	// Each generation owns a separate backing memory for its visible slice.
	page := eventPage(j.events, after, j.terminal != nil || j.publishError != "")
	copyPage := append([]settlement.Event{}, page.Items...)
	page.Items = copyPage
	return page, j.changed
}

func (j *job) notify() {
	close(j.changed)
	j.changed = make(chan struct{})
}
