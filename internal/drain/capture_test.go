package drain

import (
	"context"
	"crypto/sha256"
	"fmt"
	"os"
	"testing"
	"time"

	"reapwindow/internal/launch"
)

func TestRetainedWindowAndCompleteDigest(t *testing.T) {
	a, aw, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	b, bw, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	pair := Collect(launch.Streams{Stdout: a, Stderr: b}, 4)
	defer pair.Close()

	_, err = aw.Write([]byte("ABCDEFGHI"))
	if err != nil {
		t.Fatal(err)
	}
	if err := aw.Close(); err != nil {
		t.Fatal(err)
	}
	if err := bw.Close(); err != nil {
		t.Fatal(err)
	}
	got := pair.Settle(context.Background(), time.Second)
	want := fmt.Sprintf("%x", sha256.Sum256([]byte("ABCDEFGHI")))
	if !got.Stdout.EOF || !got.Stderr.EOF || got.Stdout.SHA256 != want || got.Stdout.Offset != 5 || string(got.Stdout.Preview) != "FGHI" {
		t.Fatalf("unexpected pipe pair: %+v", got)
	}
}

// A descendant can inherit a write end and keep it past the direct process.
// While it is still writing within the window, the collector must wait for it
// instead of closing the pipe and truncating both streams.
func TestSettleWaitsForInheritedWriters(t *testing.T) {
	a, aw, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	b, bw, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	pair := Collect(launch.Streams{Stdout: a, Stderr: b}, 64)
	defer pair.Close()

	_, _ = aw.Write([]byte("head"))
	_, _ = bw.Write([]byte("err-head"))
	go func() {
		time.Sleep(30 * time.Millisecond)
		_, _ = aw.Write([]byte("-tail"))
		_, _ = bw.Write([]byte("-err-tail"))
		_ = aw.Close()
		_ = bw.Close()
	}()
	got := pair.Settle(context.Background(), time.Second)
	if string(got.Stdout.Preview) != "head-tail" || !got.Stdout.EOF || got.Stdout.Partial {
		t.Fatalf("stdout should include the late tail: %+v", got.Stdout)
	}
	if string(got.Stderr.Preview) != "err-head-err-tail" || !got.Stderr.EOF || got.Stderr.Partial {
		t.Fatalf("stderr should include the late tail: %+v", got.Stderr)
	}
	if got.Stdout.TailWaitNS <= 0 || got.Stderr.TailWaitNS <= 0 {
		t.Fatalf("late bytes should record tail wait time: %+v", got)
	}
}

// A writer that never closes must not block the run. The retained prefix stays
// readable and is flagged partial, and the deadline ends the wait.
func TestSettleReportsPartialPrefix(t *testing.T) {
	a, aw, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	b, bw, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	defer aw.Close()
	defer bw.Close()
	pair := Collect(launch.Streams{Stdout: a, Stderr: b}, 64)

	_, _ = aw.Write([]byte("kept"))
	_, _ = bw.Write([]byte("err"))
	begin := time.Now()
	got := pair.Settle(context.Background(), 40*time.Millisecond)
	if elapsed := time.Since(begin); elapsed > time.Second {
		t.Fatalf("settle did not honour its deadline: %v", elapsed)
	}
	if !got.Stdout.Partial || !got.Stderr.Partial {
		t.Fatalf("unclosed streams should be partial: %+v", got)
	}
	if got.Stdout.EOF || got.Stderr.EOF || string(got.Stdout.Preview) != "kept" || string(got.Stderr.Preview) != "err" {
		t.Fatalf("partial streams should keep their bytes: %+v", got)
	}
}

// Cancellation of the run stops the tail wait promptly, but does not stop the
// process from having reported EOF before the cancel arrived.
func TestSettleCancelEndsWait(t *testing.T) {
	a, aw, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	b, bw, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	pair := Collect(launch.Streams{Stdout: a, Stderr: b}, 64)
	ctx, cancel := context.WithCancel(context.Background())
	go func() {
		time.Sleep(20 * time.Millisecond)
		cancel()
	}()
	begin := time.Now()
	got := pair.Settle(ctx, 5*time.Second)
	if elapsed := time.Since(begin); elapsed > time.Second {
		t.Fatalf("cancel did not end settle: %v", elapsed)
	}
	if !got.Stdout.Partial || !got.Stderr.Partial {
		t.Fatalf("unclosed streams should be partial: %+v", got)
	}
	_ = aw.Close()
	_ = bw.Close()
}

func TestRetainedByteSelection(t *testing.T) {
	for _, c := range []struct {
		query       string
		from, until int64
		err         error
	}{
		{"bytes=8-9", 8, 10, nil},
		{"bytes=-2", 8, 10, nil},
		{"bytes=5-", 5, 10, nil},
		{"bytes=9-99", 9, 10, nil},
		{"bytes=4-6", 0, 0, ErrRangeUnavailable},
		{"bytes=8-3", 0, 0, ErrRangeSyntax},
		{"bytes=1-2,3-4", 0, 0, ErrRangeSyntax},
		{"bytes=-0", 0, 0, ErrRangeUnavailable},
	} {
		got, err := Select(c.query, 10, 5)
		if err != c.err || got.From != c.from || got.Until != c.until {
			t.Fatalf("%s: got %+v %v", c.query, got, err)
		}
	}
}
