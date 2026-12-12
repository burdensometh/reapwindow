// Package drain collects separate ordered byte streams from real worker pipes.
package drain

import (
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"hash"
	"io"
	"os"
	"sync"
	"time"

	"reapwindow/internal/launch"
)

type Stream string

const (
	Stdout Stream = "stdout"
	Stderr Stream = "stderr"
)

func (s Stream) Valid() bool {
	return s == Stdout || s == Stderr
}

type Snapshot struct {
	Stream      Stream    `json:"stream"`
	Bytes       int64     `json:"bytes"`
	SHA256      string    `json:"sha256"`
	Offset      int64     `json:"preview_offset"`
	Preview     []byte    `json:"preview"`
	ReadCount   int64     `json:"reads"`
	FirstByteAt time.Time `json:"first_byte_at,omitempty"`
	LastByteAt  time.Time `json:"last_byte_at,omitempty"`
	ClosedAt    time.Time `json:"closed_at,omitempty"`
	EOF         bool      `json:"eof"`
	Interrupted bool      `json:"interrupted,omitempty"`
	Error       string    `json:"error,omitempty"`
}

// Material is the complete stdout of an upstream stage, retained for delivery
// to dependants that name it in input_from. Data is never serialized.
type Material struct {
	Bytes       int64  `json:"bytes"`
	SHA256      string `json:"sha256"`
	Limit       int64  `json:"limit,omitempty"`
	Deliverable bool   `json:"deliverable"`
	Overflow    bool   `json:"overflow,omitempty"`
	Reason      string `json:"reason,omitempty"`
	Data        []byte `json:"-"`

	// Captured reports whether this stage retained material at all. Stages
	// that no dependant consumes report no material block.
	Captured bool `json:"-"`
}

type Pair struct {
	Stdout Snapshot `json:"stdout"`
	Stderr Snapshot `json:"stderr"`
}

func (p Pair) Get(stream Stream) Snapshot {
	if stream == Stderr {
		return p.Stderr
	}
	return p.Stdout
}

type capture struct {
	mu      sync.Mutex
	s       Snapshot
	h       hash.Hash
	ring    buffer
	deliver []byte
	limit   int64
	over    bool
}

func newCapture(s Stream, bytes int, limit int64) *capture {
	return &capture{
		s:     Snapshot{Stream: s},
		h:     sha256.New(),
		ring:  buffer{data: make([]byte, bytes)},
		limit: limit,
	}
}

func (c *capture) add(p []byte) {
	now := time.Now().UTC()
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.s.Bytes == 0 {
		c.s.FirstByteAt = now
	}
	c.s.LastByteAt = now
	c.s.Bytes += int64(len(p))
	c.s.ReadCount++
	_, _ = c.h.Write(p)
	c.ring.push(p)
	if c.limit <= 0 {
		return
	}
	if c.over {
		return
	}
	if int64(len(c.deliver))+int64(len(p)) > c.limit {
		c.over = true
		c.deliver = nil
		return
	}
	c.deliver = append(c.deliver, p...)
}

func (c *capture) finish(err error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.s.ClosedAt = time.Now().UTC()
	switch {
	case errors.Is(err, io.EOF):
		c.s.EOF = true
	case errors.Is(err, os.ErrClosed):
		c.s.Interrupted = true
	case err != nil:
		c.s.Error = err.Error()
	}
}

func (c *capture) snapshot() Snapshot {
	c.mu.Lock()
	defer c.mu.Unlock()
	out := c.s
	out.SHA256 = hex.EncodeToString(c.h.Sum(nil))
	out.Preview = c.ring.read()
	out.Offset = out.Bytes - int64(len(out.Preview))
	return out
}

// material returns a complete copy of the captured stream when it is within
// the delivery limit and ended cleanly. A partial or oversized stream yields
// a not-deliverable result with an explicit reason instead of a preview.
func (c *capture) material() Material {
	c.mu.Lock()
	defer c.mu.Unlock()
	m := Material{Limit: c.limit, Bytes: c.s.Bytes}
	if c.limit <= 0 {
		// Capture disabled: this stage carries no material for dependants.
		return Material{}
	}
	m.Captured = true
	if c.over {
		m.Overflow = true
		m.Reason = "upstream stdout exceeds the delivery limit"
		return m
	}
	if !c.s.EOF {
		m.Reason = "upstream stdout did not reach a clean end of file"
		return m
	}
	m.Deliverable = true
	m.Data = append([]byte(nil), c.deliver...)
	sum := sha256.Sum256(m.Data)
	m.SHA256 = hex.EncodeToString(sum[:])
	return m
}

type Collector struct {
	files  launch.Streams
	out    *capture
	stderr *capture
	done   chan struct{}
	stop   sync.Once
}

// Collect reads both pipes. materialLimit bounds how many stdout bytes are
// retained verbatim for dependants; zero disables material capture while
// still keeping the preview window.
func Collect(files launch.Streams, preview, materialLimit int) *Collector {
	c := &Collector{
		files:  files,
		out:    newCapture(Stdout, preview, int64(materialLimit)),
		stderr: newCapture(Stderr, preview, 0),
		done:   make(chan struct{}),
	}
	go c.read()
	return c
}

func (c *Collector) read() {
	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		readPipe(c.files.Stdout, c.out)
	}()
	go func() {
		defer wg.Done()
		readPipe(c.files.Stderr, c.stderr)
	}()
	wg.Wait()
	close(c.done)
}

func readPipe(file *os.File, dst *capture) {
	defer file.Close()
	buf := make([]byte, 32*1024)
	for {
		n, err := file.Read(buf)
		if n > 0 {
			dst.add(buf[:n])
		}
		if err != nil {
			dst.finish(err)
			return
		}
	}
}

func (c *Collector) Snapshot() Pair {
	return Pair{Stdout: c.out.snapshot(), Stderr: c.stderr.snapshot()}
}

// Material returns the complete retained stdout for dependant delivery.
func (c *Collector) Material() Material {
	return c.out.material()
}

func (c *Collector) Done() <-chan struct{} {
	return c.done
}

func (c *Collector) Close() {
	c.stop.Do(c.files.Close)
}

func (c *Collector) Settle(grace time.Duration) Pair {
	timer := time.NewTimer(grace)
	defer timer.Stop()
	select {
	case <-c.done:
	case <-timer.C:
		c.Close()
		<-c.done
	}
	return c.Snapshot()
}
