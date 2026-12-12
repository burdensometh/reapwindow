package usage

import (
	"os"
	"path/filepath"
	"strconv"
	"testing"

	"reapwindow/internal/launch"
)

const statLine = "S 11 15 1 0 0 0 5 0 2 0 24 13 0 0 0 0 0 0 982 0 3"

func fakeProc(t *testing.T, pid int, io string) Proc {
	t.Helper()
	root := t.TempDir()
	dir := filepath.Join(root, strconv.Itoa(pid))
	if err := os.MkdirAll(dir, 0700); err != nil {
		t.Fatal(err)
	}
	stat := strconv.Itoa(pid) + " (worker) " + statLine
	if err := os.WriteFile(filepath.Join(dir, "stat"), []byte(stat), 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "io"), []byte(io), 0600); err != nil {
		t.Fatal(err)
	}
	return Proc{root: root, hertz: 100, page: 4096}
}

const zeroIO = "syscr: 0\nrchar: 0\nwchar: 0\nsyscw: 0\nread_bytes: 0\nwrite_bytes: 0\ncancelled_write_bytes: 0\n"

func TestUnsampledExitKeepsUnknownIOButObservedCPU(t *testing.T) {
	o := NewObserver(Proc{}, 4321)
	got := o.Close(launch.Exit{UserNS: 3_000_000, SystemNS: 1_000_000, BlockOut: 8})
	if cpu, read, write := got.Evidence(); cpu != BasisObserved || read != BasisUnknown || write != BasisUnknown {
		t.Fatalf("bases cpu=%s read=%s write=%s", cpu, read, write)
	}
	if got.WriteBytes != 0 || got.CPUBasis != BasisObserved {
		t.Fatalf("unexpected reading: %+v", got)
	}
	charge := Policy{Version: 1, Rates: Rates{CPUMilliPerMS: 2, ReadMilliPerKiB: 1, WriteMilliPerKiB: 3}}.Price(got)
	if charge.Complete || charge.CPUUnits != 8 || charge.WriteUnits != 0 || len(charge.Unpriced) != 2 {
		t.Fatalf("unknown IO must stay unpriced with CPU still computed: %+v", charge)
	}
}

func TestSampledZeroIsProvenZero(t *testing.T) {
	o := NewObserver(fakeProc(t, 1234, zeroIO), 1234)
	o.Record()
	got := o.Close(launch.Exit{UserNS: 1_000_000})
	if _, read, write := got.Evidence(); read != BasisZero || write != BasisZero {
		t.Fatalf("sampled zero must be proven zero: %+v", got)
	}
	charge := Policy{Version: 1, Rates: Rates{CPUMilliPerMS: 1}}.Price(got)
	if !charge.Complete {
		t.Fatalf("sampled zero charge should be complete: %+v", charge)
	}
}

func TestZeroBytesWithExitBlocksBecomesUnknown(t *testing.T) {
	o := NewObserver(fakeProc(t, 1234, zeroIO), 1234)
	o.Record()
	// The sample showed no writes, but the kernel charged blocks to the exited
	// process. The byte count was not final, so it is unknown, not zero.
	got := o.Close(launch.Exit{UserNS: 1_000_000, BlockOut: 16})
	if _, read, write := got.Evidence(); read != BasisZero || write != BasisUnknown {
		t.Fatalf("bases read=%s write=%s", read, write)
	}
}

func TestSealedReadingIgnoresLaterSamples(t *testing.T) {
	o := NewObserver(fakeProc(t, 1234, zeroIO), 1234)
	o.Record()
	sealed := o.Close(launch.Exit{UserNS: 1_000_000, BlockOut: 0})
	// Any later observation must not revise the sealed reading.
	again := o.Record()
	reclosed := o.Close(launch.Exit{UserNS: 9_000_000, BlockIn: 99, BlockOut: 99})
	for _, changed := range []Reading{again, reclosed} {
		if changed.UserNS != sealed.UserNS || changed.BlockIn != sealed.BlockIn ||
			changed.BlockOut != sealed.BlockOut || changed.ReadBasis != sealed.ReadBasis ||
			changed.WriteBasis != sealed.WriteBasis || changed.Attempts != sealed.Attempts {
			t.Fatalf("sealed reading changed: sealed=%+v changed=%+v", sealed, changed)
		}
	}
	if _, _, write := reclosed.Evidence(); write != BasisZero {
		t.Fatalf("sealed write basis changed to %s", write)
	}
}
