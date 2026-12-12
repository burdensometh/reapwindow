// Package drain collects separate ordered byte streams from real worker pipes.
package drain

import (
	"context"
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
	// TailWaitNS is how long a byte kept arriving after the direct process was
	// reaped. Partial means the writer was still open when the drain window
	// closed, so the collected bytes are a prefix and may be incomplete.
	TailWaitNS int64 `json:"tail_wait_ns,omitempty"`
	Partial    bool  `json:"partial,omitempty"`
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
	exited  bool
	exitAt  time.Time
	changed func()
}

func newCapture(s Stream, bytes int, changed func()) *capture {
	return &capture{
		s:       Snapshot{Stream: s},
		h:       sha256.New(),
		ring:    buffer{data: make([]byte, bytes)},
		changed: changed,
	}
}

func (c *capture) add(p []byte) {
	now := time.Now().UTC()
	c.mu.Lock()
	if c.exited && now.After(c.exitAt) {
		c.s.TailWaitNS = now.Sub(c.exitAt).Nanoseconds()
	}
	if c.s.Bytes == 0 {
		c.s.FirstByteAt = now
	}
	c.s.LastByteAt = now
	c.s.Bytes += int64(len(p))
	c.s.ReadCount++
	_, _ = c.h.Write(p)
	c.ring.push(p)
	c.mu.Unlock()
	c.changed()
}

func (c *capture) finish(err error) {
	c.mu.Lock()
	c.s.ClosedAt = time.Now().UTC()
	switch {
	case errors.Is(err, io.EOF):
		c.s.EOF = true
	case errors.Is(err, os.ErrClosed):
		c.s.Interrupted = true
	case err != nil:
		c.s.Error = err.Error()
	}
	c.mu.Unlock()
	c.changed()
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

// MarkExit records when the direct process was reaped so later bytes on either
// stream can be attributed to a writer that outlived it. It is safe to call
// more than once; only the first timestamp is kept.
func (c *Collector) MarkExit(at time.Time) {
	c.out.markExit(at)
	c.stderr.markExit(at)
}

func (c *capture) markExit(at time.Time) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	if !c.exited {
		c.exited, c.exitAt = true, at
	}
	return !c.s.ClosedAt.IsZero()
}

func (c *capture) ended() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return !c.s.ClosedAt.IsZero()
}

// markPartial records that the drain window closed while the writer may still
// have had more bytes. A stream that reached EOF is left complete.
func (c *capture) markPartial() {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.s.EOF {
		return
	}
	if c.s.ClosedAt.IsZero() {
		c.s.ClosedAt = time.Now().UTC()
	}
	c.s.Partial = true
}

type Collector struct {
	files  launch.Streams
	out    *capture
	stderr *capture
	done   chan struct{}
	stop   sync.Once

	mu      sync.Mutex
	changed chan struct{}
}

func Collect(files launch.Streams, preview int) *Collector {
	c := &Collector{
		files:   files,
		done:    make(chan struct{}),
		changed: make(chan struct{}),
	}
	c.out = newCapture(Stdout, preview, c.signal)
	c.stderr = newCapture(Stderr, preview, c.signal)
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

// signal wakes anyone waiting on either stream. Each call replaces the channel
// so a waiter that fetched the previous one can observe the next change.
func (c *Collector) signal() {
	c.mu.Lock()
	close(c.changed)
	c.changed = make(chan struct{})
	c.mu.Unlock()
}

func (c *Collector) wait() <-chan struct{} {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.changed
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

func (c *Collector) Done() <-chan struct{} {
	return c.done
}

func (c *Collector) Close() {
	c.stop.Do(c.files.Close)
}

// Settle bounds how long the read halves may keep draining after the direct
// process was reaped. It returns as soon as both streams end; otherwise the
// earliest of ctx cancellation and grace stops the wait. Streams still open at
// that point are marked Partial so the retained prefix remains queryable.
func (c *Collector) Settle(ctx context.Context, grace time.Duration) Pair {
	// Adopt the caller's reaping instant if it was recorded already; otherwise
	// the moment of settling is the best available approximation.
	c.MarkExit(time.Now().UTC())
	pending := make([]*capture, 0, 2)
	for _, stream := range []*capture{c.out, c.stderr} {
		if !stream.ended() {
			pending = append(pending, stream)
		}
	}
	if len(pending) == 0 {
		return c.Snapshot()
	}

	timer := time.NewTimer(grace)
	defer timer.Stop()

	for len(pending) > 0 {
		// Read the wake channel before rechecking state so no close or byte
		// that lands between the check and the wait can be missed.
		wake := c.wait()
		pending = pending[:0]
		for _, stream := range []*capture{c.out, c.stderr} {
			if !stream.ended() {
				pending = append(pending, stream)
			}
		}
		if len(pending) == 0 {
			return c.Snapshot()
		}
		if ctx.Err() != nil {
			return c.halt(pending)
		}
		select {
		case <-wake:
		case <-c.done:
			return c.Snapshot()
		case <-ctx.Done():
			return c.halt(pending)
		case <-timer.C:
			return c.halt(pending)
		}
	}
	return c.Snapshot()
}

// stop closes the read halves and waits for the readers to publish what they
// already had. Writers that still hold an inherited descriptor will fail on
// the next write.
func (c *Collector) halt(pending []*capture) Pair {
	c.Close()
	<-c.done
	for _, stream := range pending {
		stream.markPartial()
	}
	return c.Snapshot()
}
