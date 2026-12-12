package settlement

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"os"
	"slices"
	"time"

	"reapwindow/internal/drain"
	"reapwindow/internal/stages"
	"reapwindow/internal/usage"
)

type Evidence struct {
	ID            string          `json:"id"`
	Version       int             `json:"version"`
	ReceiptBytes  int             `json:"receipt_bytes"`
	ReceiptSHA256 string          `json:"receipt_sha256"`
	InputSHA256   string          `json:"input_sha256"`
	AcceptedAt    time.Time       `json:"accepted_at"`
	TerminalAt    time.Time       `json:"terminal_at"`
	TerminalState stages.Status   `json:"terminal_state"`
	EventCount    int             `json:"event_count"`
	LastEvent     *Event          `json:"last_event,omitempty"`
	StageIDs      []EvidenceStage `json:"stage_evidence"`
}

type EvidenceStage struct {
	Name              string           `json:"name"`
	State             stages.Status    `json:"state"`
	PID               int              `json:"pid,omitempty"`
	ExitCode          *int             `json:"exit_code,omitempty"`
	ExitSignal        string           `json:"exit_signal,omitempty"`
	CPUOrigin         string           `json:"cpu_origin,omitempty"`
	CPUBasis          usage.Basis      `json:"cpu_basis,omitempty"`
	IOOrigin          string           `json:"io_origin,omitempty"`
	ReadBasis         usage.Basis      `json:"read_basis,omitempty"`
	WriteBasis        usage.Basis      `json:"write_basis,omitempty"`
	ChargeComplete    bool             `json:"charge_complete"`
	Unpriced          []string         `json:"unpriced,omitempty"`
	SampledStartTicks uint64           `json:"sampled_start_ticks,omitempty"`
	Streams           []StreamEvidence `json:"streams"`
}

type StreamEvidence struct {
	Name         drain.Stream    `json:"name"`
	SourceBytes  int64           `json:"source_bytes"`
	SourceSHA256 string          `json:"source_sha256"`
	SourceEOF    bool            `json:"source_eof"`
	Artifact     ArchiveEvidence `json:"artifact"`
}

type ArchiveEvidence struct {
	Available bool `json:"available"`
	Verified  bool `json:"verified"`
	Artifact  `json:"descriptor"`
}

// ReceiptEvidence fingerprints the actual immutable record bytes and reports
// which stream fragments can still be read and verified from storage.
func (l *Ledger) ReceiptEvidence(id string) (Evidence, error) {
	if !ValidID(id) {
		return Evidence{}, os.ErrNotExist
	}
	file, err := os.Open(l.historyPath(id))
	if err != nil {
		return Evidence{}, err
	}
	defer file.Close()
	data, err := io.ReadAll(io.LimitReader(file, maxJSON+1))
	if err != nil {
		return Evidence{}, err
	}
	if len(data) > maxJSON {
		return Evidence{}, errors.New("receipt exceeds read bound")
	}
	var receipt Receipt
	if err := json.Unmarshal(data, &receipt); err != nil {
		return Evidence{}, err
	}
	if receipt.Admission.ID != id {
		return Evidence{}, errors.New("receipt evidence has a different identity")
	}
	if err := receipt.Validate(); err != nil {
		return Evidence{}, err
	}
	digest := sha256.Sum256(data)
	result := Evidence{
		ID: id, Version: receipt.Version, ReceiptBytes: len(data), ReceiptSHA256: hex.EncodeToString(digest[:]),
		InputSHA256: receipt.Admission.InputHash, AcceptedAt: receipt.Admission.AcceptedAt,
		TerminalAt: receipt.FinishedAt, TerminalState: receipt.Status, EventCount: len(receipt.Events),
		StageIDs: make([]EvidenceStage, 0, len(receipt.Stages)),
	}
	if len(receipt.Events) > 0 {
		result.LastEvent = &receipt.Events[len(receipt.Events)-1]
	}
	for _, line := range receipt.Stages {
		cpuBasis, readBasis, writeBasis := line.Charge.Evidence(line.Usage)
		item := EvidenceStage{
			Name: line.Outcome.Key, State: line.Outcome.Status, PID: line.Outcome.PID,
			CPUOrigin: line.Usage.CPUOrigin, CPUBasis: cpuBasis,
			IOOrigin: line.Usage.IOOrigin, ReadBasis: readBasis, WriteBasis: writeBasis,
			ChargeComplete: line.Charge.Complete, Unpriced: slices.Clone(line.Charge.Unpriced),
			SampledStartTicks: line.Usage.Identity.StartTicks, Streams: make([]StreamEvidence, 0, 2),
		}
		if line.Outcome.Exit != nil {
			item.ExitCode = &line.Outcome.Exit.Code
			item.ExitSignal = line.Outcome.Exit.Signal
		}
		for _, name := range []drain.Stream{drain.Stdout, drain.Stderr} {
			s := line.Output.Get(name)
			ref := line.Artifact.Get(name)
			if !s.Stream.Valid() && ref.SHA256 == "" {
				continue
			}
			_, err := l.ReadArtifact(id, item.Name, name, ref)
			item.Streams = append(item.Streams, StreamEvidence{
				Name: name, SourceBytes: s.Bytes, SourceSHA256: s.SHA256, SourceEOF: s.EOF,
				Artifact: ArchiveEvidence{Available: ref.SHA256 != "" && !errors.Is(err, os.ErrNotExist),
					Verified: err == nil, Artifact: ref},
			})
		}
		result.StageIDs = append(result.StageIDs, item)
	}
	return result, nil
}
