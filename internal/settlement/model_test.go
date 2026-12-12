package settlement

import (
	"testing"
	"time"

	"reapwindow/internal/launch"
	"reapwindow/internal/stages"
	"reapwindow/internal/usage"
)

func reading(pid int, userNS uint64, read, write uint64) usage.Reading {
	r := usage.Reading{
		Identity: usage.Identity{PID: pid}, UserNS: userNS, ReadBytes: read, WriteBytes: write,
		CPUOrigin: "wait", CPUBasis: usage.BasisObserved, Final: true,
	}
	if read > 0 || write > 0 {
		r.IOOrigin = "proc"
		r.ReadBasis = usage.BasisObserved
		r.WriteBasis = usage.BasisObserved
	}
	return r
}

func lineFor(t *testing.T, key string, r usage.Reading, rates usage.Rates) StageLine {
	t.Helper()
	p := usage.Policy{Version: 1, EffectiveAt: time.Unix(1, 0).UTC(), Rates: rates}
	return StageLine{
		Outcome: stages.Outcome{Key: key, Status: stages.Succeeded, FinishedAt: time.Unix(2, 0).UTC()},
		Usage:   r, Charge: p.Price(r),
	}
}

func receiptOf(t *testing.T, lines ...StageLine) Receipt {
	t.Helper()
	spec := stages.Spec{Name: "t", Stages: make([]stages.Stage, 0, len(lines))}
	var totals usage.Totals
	for _, line := range lines {
		spec.Stages = append(spec.Stages, stages.Stage{Key: line.Outcome.Key, Recipe: launch.Recipe{Mode: launch.Emit}})
		totals.Apply(line.Usage, line.Charge)
	}
	spec, err := stages.Normalize(spec)
	if err != nil {
		t.Fatal(err)
	}
	a := Admission{
		Version: Version, ID: "0123456789abcdef01234567", AcceptedAt: time.Unix(1, 0).UTC(),
		Spec: spec, InputHash: spec.Fingerprint(), PolicyAtAdmission: 1,
	}
	if err := a.Validate(); err != nil {
		t.Fatal(err)
	}
	return Receipt{
		Version: Version, Admission: a, Status: stages.Succeeded, FinishedAt: time.Unix(3, 0).UTC(),
		PolicyVersion: 1, Stages: lines, Totals: totals,
		Events: []Event{{Seq: 1, At: time.Unix(2, 0).UTC(), Kind: "run_closed"}},
	}
}

func TestUnpricedIOKeepsComputableUnitsAuditable(t *testing.T) {
	// No proc sample: bytes unknown, CPU known from wait.
	unknown := reading(10, 5_000_000, 0, 0)
	unknown.IOOrigin = "unavailable"
	unknown.ReadBasis = usage.BasisUnknown
	unknown.WriteBasis = usage.BasisUnknown
	r := receiptOf(t, lineFor(t, "w", unknown, usage.Rates{CPUMilliPerMS: 2, WriteMilliPerKiB: 3}))
	line := r.Stages[0]
	if line.Charge.Complete || line.Charge.CPUUnits == 0 || line.Charge.Total != line.Charge.CPUUnits {
		t.Fatalf("unpriced I/O must keep CPU units: %+v", line.Charge)
	}
	if err := r.Validate(); err != nil {
		t.Fatalf("receipt with unknown I/O must still be valid evidence: %v", err)
	}
}

func TestChargeClaimingZeroForUnknownIsRejected(t *testing.T) {
	unknown := reading(10, 5_000_000, 0, 0)
	unknown.IOOrigin = "unavailable"
	unknown.ReadBasis = usage.BasisUnknown
	unknown.WriteBasis = usage.BasisUnknown
	line := lineFor(t, "w", unknown, usage.Rates{CPUMilliPerMS: 2})
	// Forge the old behaviour: mark it complete at zero.
	line.Charge.Complete = true
	line.Charge.Unpriced = nil
	r := receiptOf(t, line)
	if err := r.Validate(); err == nil {
		t.Fatal("a charge that settles unknown I/O at zero must be rejected")
	}
}

func TestLegacyReceiptWithoutBasisStillValidates(t *testing.T) {
	r := receiptOf(t, lineFor(t, "w", reading(10, 1_000_000, 0, 0), usage.Rates{CPUMilliPerMS: 2}))
	// Emulate a record sealed by the old code: no basis, no completeness.
	for i := range r.Stages {
		r.Stages[i].Usage.CPUBasis = ""
		r.Stages[i].Usage.ReadBasis = ""
		r.Stages[i].Usage.WriteBasis = ""
		r.Stages[i].Charge.CPUBasis = ""
		r.Stages[i].Charge.ReadBasis = ""
		r.Stages[i].Charge.WriteBasis = ""
		r.Stages[i].Charge.Complete = false
		r.Stages[i].Charge.Unpriced = nil
	}
	var totals usage.Totals
	for _, line := range r.Stages {
		totals.Apply(line.Usage, line.Charge)
	}
	totals.Complete, totals.Unpriced, totals.UnknownIO = false, 0, 0
	r.Totals = totals
	if err := r.Validate(); err != nil {
		t.Fatalf("legacy receipt must remain readable: %v", err)
	}
}

func TestCompareReportsUnknownInsteadOfZero(t *testing.T) {
	known := lineFor(t, "w", reading(10, 2_000_000, 4096, 4096), usage.Rates{CPUMilliPerMS: 2, ReadMilliPerKiB: 1, WriteMilliPerKiB: 3})
	unknownReading := reading(11, 2_000_000, 0, 0)
	unknownReading.IOOrigin = "unavailable"
	unknownReading.ReadBasis = usage.BasisUnknown
	unknownReading.WriteBasis = usage.BasisUnknown
	unknown := lineFor(t, "w", unknownReading, usage.Rates{CPUMilliPerMS: 2, ReadMilliPerKiB: 1, WriteMilliPerKiB: 3})

	left, right := receiptOf(t, known), receiptOf(t, unknown)
	right.Admission = left.Admission
	diff := Compare(left, right)
	usageDiff := diff.StageDifferences[0].Usage
	if usageDiff.Write.Comparable || usageDiff.Read.Comparable || usageDiff.Charge.Comparable {
		t.Fatalf("unknown I/O must not be comparable: %+v", usageDiff)
	}
	if usageDiff.Unknown == 0 {
		t.Fatal("unknown components should be counted")
	}
	if !usageDiff.CPU.Comparable {
		t.Fatalf("observed CPU should stay comparable: %+v", usageDiff)
	}
}

func TestOldRateQuoteDoesNotSettleUnknownIO(t *testing.T) {
	unknownReading := reading(10, 5_000_000, 0, 0)
	unknownReading.IOOrigin = "unavailable"
	unknownReading.ReadBasis = usage.BasisUnknown
	unknownReading.WriteBasis = usage.BasisUnknown
	old := usage.Policy{Version: 1, EffectiveAt: time.Unix(1, 0).UTC(), Rates: usage.Rates{CPUMilliPerMS: 2, WriteMilliPerKiB: 9}}
	charge := old.Price(unknownReading)
	if charge.Complete {
		t.Fatal("an old-rate quote must not claim the unknown write is settled")
	}
	if charge.CPUUnits == 0 || charge.WriteUnits != 0 {
		t.Fatalf("expected computable CPU and unpriced write: %+v", charge)
	}
}
