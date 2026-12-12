package control

import (
	"errors"
	"fmt"
	"log"
	"net/http"
	"strconv"
	"strings"

	"reapwindow/internal/drain"
	"reapwindow/internal/stages"
)

type retainedOutput struct {
	data    []byte
	offset  int64
	total   int64
	eof     bool
	partial bool
	digest  string
}

func (e *Engine) runOutput(w http.ResponseWriter, r *http.Request) error {
	stream := drain.Stream(r.PathValue("stream"))
	stage := r.PathValue("stage")
	id := r.PathValue("id")
	if !stream.Valid() || !stages.ValidKey(stage) {
		return errNotFound()
	}
	result, err := e.output(id, stage, stream)
	if err != nil {
		return err
	}
	return result.writeTo(w, r)
}

func (e *Engine) output(id, stage string, stream drain.Stream) (retainedOutput, error) {
	if j := e.lookup(id); j != nil && !e.ledger.Has(id) {
		s, ok := j.pipe(stage, stream)
		if !ok {
			return retainedOutput{}, errNotFound()
		}
		return retainedOutput{data: s.Preview, offset: s.Offset, total: s.Bytes, eof: s.EOF, partial: s.Partial}, nil
	}

	r, err := e.ledger.Read(id)
	if err != nil {
		return retainedOutput{}, err
	}
	line, ok := r.Stage(stage)
	if !ok {
		return retainedOutput{}, errNotFound()
	}
	ref := line.Artifact.Get(stream)
	data, err := e.ledger.ReadArtifact(id, stage, stream, ref)
	if err != nil {
		return retainedOutput{}, err
	}
	s := line.Output.Get(stream)
	return retainedOutput{
		data: data, offset: ref.Offset, total: ref.Offset + int64(ref.Length),
		eof: s.EOF, partial: s.Partial, digest: ref.SHA256,
	}, nil
}

func (j *job) pipe(stage string, stream drain.Stream) (drain.Snapshot, bool) {
	j.mu.Lock()
	defer j.mu.Unlock()
	if live := j.live[stage]; live != nil {
		return live.collector.Snapshot().Get(stream), true
	}
	if line, ok := j.lines[stage]; ok {
		s := line.Output.Get(stream)
		return s, s.Stream.Valid()
	}
	return drain.Snapshot{}, false
}

func (s retainedOutput) writeTo(w http.ResponseWriter, r *http.Request) error {
	headers := w.Header()
	headers.Set("Accept-Ranges", "bytes")
	headers.Set("Content-Type", "application/octet-stream")
	headers.Set("X-ReapWindow-Stream-Bytes", strconv.FormatInt(s.total, 10))
	headers.Set("X-ReapWindow-EOF", strconv.FormatBool(s.eof))
	headers.Set("X-ReapWindow-Partial", strconv.FormatBool(s.partial))
	headers.Set("X-ReapWindow-Offset", strconv.FormatInt(s.offset, 10))
	var tag string
	if s.digest != "" {
		tag = fmt.Sprintf("\"sha256:%s\"", s.digest)
		headers.Set("ETag", tag)
	}
	if tag != "" && matchesETag(r.Header.Get("If-None-Match"), tag) {
		w.WriteHeader(http.StatusNotModified)
		return nil
	}

	response := s.data
	status := http.StatusOK
	requested := r.Header.Get("Range")
	if ifRange := r.Header.Get("If-Range"); ifRange != "" && ifRange != tag {
		requested = ""
	}
	if requested != "" {
		selection, err := drain.Select(requested, s.total, s.offset)
		if errors.Is(err, drain.ErrRangeUnavailable) {
			headers.Set("Content-Range", fmt.Sprintf("bytes */%d", s.total))
			return render(w, http.StatusRequestedRangeNotSatisfiable, struct {
				RetainedFrom int64 `json:"retained_from"`
				Bytes        int64 `json:"bytes"`
			}{s.offset, s.total})
		}
		if err != nil {
			return invalid("%v", err)
		}
		status = http.StatusPartialContent
		headers.Set("Content-Range", selection.Header(s.total))
		headers.Set("X-ReapWindow-Offset", strconv.FormatInt(selection.From, 10))
		response = response[selection.From-s.offset : selection.Until-s.offset]
	}
	headers.Set("Content-Length", strconv.Itoa(len(response)))
	w.WriteHeader(status)
	if _, err := w.Write(response); err != nil {
		log.Printf("stream response: %v", err)
	}
	return nil
}

func matchesETag(values, etag string) bool {
	for _, candidate := range strings.Split(values, ",") {
		tag := strings.TrimPrefix(strings.TrimSpace(candidate), "W/")
		if tag == "*" || tag == etag {
			return true
		}
	}
	return false
}
