package settlement

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"os"

	"reapwindow/internal/drain"
	"reapwindow/internal/stages"
)

type Audit struct {
	ID       string        `json:"id"`
	OK       bool          `json:"ok"`
	Stages   int           `json:"stages"`
	Streams  []AuditStream `json:"streams"`
	Findings []Finding     `json:"findings"`
}

type Finding struct {
	Code   string       `json:"code"`
	Stage  string       `json:"stage"`
	Stream drain.Stream `json:"stream,omitempty"`
}

type AuditStream struct {
	Stage            string       `json:"stage"`
	Stream           drain.Stream `json:"stream"`
	Bytes            int64        `json:"bytes"`
	PreviewBytes     int          `json:"preview_bytes"`
	PreviewOffset    int64        `json:"preview_offset"`
	ArtifactVerified bool         `json:"artifact_verified"`
	FullyRepresented bool         `json:"fully_represented"`
	EOF              bool         `json:"eof"`
}

func (l *Ledger) Audit(id string) (Audit, error) {
	r, err := l.Read(id)
	if err != nil {
		return Audit{}, err
	}
	report := Audit{
		ID: id, Stages: len(r.Stages), OK: true,
		Streams: make([]AuditStream, 0, 2*len(r.Stages)), Findings: make([]Finding, 0),
	}
	for _, line := range r.Stages {
		report.checkOutcome(line.Outcome)
		report.checkMaterial(r.Stages, line)
		for _, stream := range []drain.Stream{drain.Stdout, drain.Stderr} {
			report.checkStream(l, line, stream)
		}
	}
	return report, nil
}

// checkMaterial verifies that a stage which received an input_from stream
// was handed a complete artifact whose size and digest match the sender's
// own material record. Preview bytes are never a valid substitute.
func (r *Audit) checkMaterial(lines []StageLine, line StageLine) {
	out := line.Outcome
	if out.MaterialFrom == "" || out.PID == 0 {
		return
	}
	sender, ok := senderLine(lines, out.MaterialFrom)
	if !ok {
		r.find("material_sender_missing", out.Key, "")
		return
	}
	m := sender.Material
	if m == nil || !m.Deliverable {
		r.find("material_sender_incomplete", out.Key, "")
		return
	}
	if int64(out.InputBytes) != m.Bytes || out.InputSHA256 != m.SHA256 {
		r.find("material_bytes_differ_from_sender", out.Key, "")
	}
}

func (r *Audit) find(code, stage string, stream drain.Stream) {
	r.OK = false
	r.Findings = append(r.Findings, Finding{code, stage, stream})
}

func senderLine(lines []StageLine, key string) (StageLine, bool) {
	for _, line := range lines {
		if line.Outcome.Key == key {
			return line, true
		}
	}
	return StageLine{}, false
}

func (r *Audit) checkOutcome(out stages.Outcome) {
	if out.PID == 0 {
		if out.Exit != nil || !out.ExitedAt.IsZero() {
			r.find("unstarted_process_has_exit", out.Key, "")
		}
		return
	}
	if out.StartedAt.IsZero() {
		r.find("pid_missing_start", out.Key, "")
	}
	if out.Exit == nil || out.ExitedAt.IsZero() {
		r.find("closed_pid_missing_exit", out.Key, "")
		return
	}
	if !out.Exit.At.Equal(out.ExitedAt) || out.ExitedAt.Before(out.StartedAt) {
		r.find("inconsistent_exit_clock", out.Key, "")
	}
	if out.FinishedAt.Before(out.ExitedAt) {
		r.find("finish_before_exit", out.Key, "")
	}
}

func (r *Audit) checkStream(l *Ledger, line StageLine, stream drain.Stream) {
	c := line.Output.Get(stream)
	a := line.Artifact.Get(stream)
	key := line.Outcome.Key
	if c.Stream == "" && a.SHA256 == "" {
		return
	}
	result := AuditStream{
		Stage: key, Stream: stream, Bytes: c.Bytes,
		PreviewOffset: c.Offset, PreviewBytes: len(c.Preview), EOF: c.EOF,
	}
	result.FullyRepresented = c.EOF && c.Offset == 0 && c.Bytes == int64(len(c.Preview))
	if !streamMatches(c, a, stream) {
		r.find("artifact_metadata_differs_from_stream", key, stream)
	}
	data, err := l.ReadArtifact(r.ID, key, stream, a)
	switch {
	case errors.Is(err, os.ErrNotExist):
		r.find("artifact_absent", key, stream)
	case err != nil:
		r.find("artifact_unreadable_or_digest_mismatch", key, stream)
	case !bytes.Equal(data, c.Preview):
		r.find("artifact_differs_from_receipt_preview", key, stream)
	default:
		result.ArtifactVerified = true
	}
	if result.FullyRepresented {
		hash := sha256.Sum256(c.Preview)
		if hex.EncodeToString(hash[:]) != c.SHA256 {
			r.find("complete_stream_digest_mismatch", key, stream)
		}
	}
	r.Streams = append(r.Streams, result)
}

func streamMatches(c drain.Snapshot, a Artifact, stream drain.Stream) bool {
	if c.Stream != stream {
		return false
	}
	if c.Bytes < 0 || c.Offset < 0 || c.Offset > c.Bytes || c.Bytes-c.Offset != int64(len(c.Preview)) {
		return false
	}
	return a.Offset == c.Offset && a.Length == len(c.Preview)
}
