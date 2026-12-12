package drain

import (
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
	pair := Collect(launch.Streams{Stdout: a, Stderr: b}, 4, 0)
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
	got := pair.Settle(time.Second)
	want := fmt.Sprintf("%x", sha256.Sum256([]byte("ABCDEFGHI")))
	if !got.Stdout.EOF || !got.Stderr.EOF || got.Stdout.SHA256 != want || got.Stdout.Offset != 5 || string(got.Stdout.Preview) != "FGHI" {
		t.Fatalf("unexpected pipe pair: %+v", got)
	}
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

func TestMaterialDeliversWholeStreamNotPreview(t *testing.T) {
	a, aw, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	b, bw, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	pair := Collect(launch.Streams{Stdout: a, Stderr: b}, 4, 64)
	defer pair.Close()

	payload := []byte("ABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789")
	if _, err := aw.Write(payload); err != nil {
		t.Fatal(err)
	}
	if err := aw.Close(); err != nil {
		t.Fatal(err)
	}
	if err := bw.Close(); err != nil {
		t.Fatal(err)
	}
	pair.Settle(time.Second)

	got := pair.Material()
	want := fmt.Sprintf("%x", sha256.Sum256(payload))
	if !got.Deliverable || got.Bytes != int64(len(payload)) || got.SHA256 != want || string(got.Data) != string(payload) {
		t.Fatalf("material should carry the whole stream: %+v", got)
	}
	if preview := pair.Snapshot().Stdout; string(preview.Preview) != "6789" || preview.Offset != 32 {
		t.Fatalf("preview must stay a suffix window: %+v", preview)
	}
}

func TestMaterialRejectsOverflow(t *testing.T) {
	a, aw, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	b, bw, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	pair := Collect(launch.Streams{Stdout: a, Stderr: b}, 4, 8)
	defer pair.Close()

	if _, err := aw.Write([]byte("ABCDEFGHIJ")); err != nil {
		t.Fatal(err)
	}
	aw.Close()
	bw.Close()
	pair.Settle(time.Second)

	got := pair.Material()
	if got.Deliverable || !got.Overflow || got.Bytes != 10 || got.Data != nil {
		t.Fatalf("oversize stream must not be delivered: %+v", got)
	}
}

func TestMaterialRequiresCleanEOF(t *testing.T) {
	c := newCapture(Stdout, 4, 64)
	c.add([]byte("ABCDEFGH"))
	c.finish(os.ErrClosed) // reader interrupted, no clean EOF

	got := c.material()
	if got.Deliverable || got.Reason == "" {
		t.Fatalf("unclean end must not be delivered: %+v", got)
	}
}
