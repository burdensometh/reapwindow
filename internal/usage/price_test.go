package usage

import (
	"testing"
)

func TestPoliciesVersionResolution(t *testing.T) {
	policies, err := NewPolicies(nil)
	if err != nil {
		t.Fatalf("NewPolicies: %v", err)
	}
	first := policies.Current()
	if first.Version != 1 {
		t.Fatalf("initial version = %d, want 1", first.Version)
	}

	pinned, ok := policies.Version(1)
	if !ok || pinned.Version != 1 || pinned.Rates != first.Rates {
		t.Fatalf("Version(1) = %+v ok=%v, want revision 1", pinned, ok)
	}

	second, err := policies.Change(Rates{CPUMilliPerMS: 9, ReadMilliPerKiB: 8, WriteMilliPerKiB: 7},
		func([]Policy) error { return nil })
	if err != nil {
		t.Fatalf("Change: %v", err)
	}
	if second.Version != 2 {
		t.Fatalf("changed version = %d, want 2", second.Version)
	}
	if policies.Current().Version != 2 {
		t.Fatalf("current version = %d, want 2", policies.Current().Version)
	}

	// The pinned revision must remain resolvable and keep its original rates
	// after a hot rate change.
	again, ok := policies.Version(1)
	if !ok {
		t.Fatal("pinned revision 1 disappeared after a rate change")
	}
	if again.Rates != first.Rates {
		t.Fatalf("pinned rates drifted: got %+v want %+v", again.Rates, first.Rates)
	}
	if latest, ok := policies.Version(2); !ok || latest.Rates != second.Rates {
		t.Fatalf("Version(2) = %+v ok=%v, want new rates %+v", latest, ok, second.Rates)
	}

	for _, missing := range []uint64{0, 3, 99} {
		if _, ok := policies.Version(missing); ok {
			t.Fatalf("Version(%d) resolved unexpectedly", missing)
		}
	}
}

func TestPinnedChargeIgnoresLaterRates(t *testing.T) {
	policies, err := NewPolicies(nil)
	if err != nil {
		t.Fatalf("NewPolicies: %v", err)
	}
	pinned, _ := policies.Version(1)
	reading := Reading{UserNS: 5_000_000, SystemNS: 5_000_000, ReadBytes: 2048, WriteBytes: 1024}
	want := pinned.Price(reading)
	if want.PolicyVersion != 1 {
		t.Fatalf("charge version = %d, want 1", want.PolicyVersion)
	}

	if _, err := policies.Change(Rates{CPUMilliPerMS: 100, ReadMilliPerKiB: 100, WriteMilliPerKiB: 100},
		func([]Policy) error { return nil }); err != nil {
		t.Fatalf("Change: %v", err)
	}

	got := pinned.Price(reading)
	if got != want {
		t.Fatalf("pinned charge changed after rate update: got %+v want %+v", got, want)
	}
	if current := policies.Current().Price(reading); current == got {
		t.Fatal("current revision produced the same charge as the pinned revision")
	}
}

func TestZeroUsageLineStillIdentifiesPolicy(t *testing.T) {
	p, _ := NewPolicies(nil)
	policy, _ := p.Version(1)
	charge := policy.Price(Reading{})
	if charge.PolicyVersion != 1 || charge.Total != 0 {
		t.Fatalf("zero-usage charge = %+v, want version 1 with zero units", charge)
	}
}
