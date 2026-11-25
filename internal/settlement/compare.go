package settlement

import (
	"cmp"
	"slices"

	"reapwindow/internal/drain"
	"reapwindow/internal/stages"
	"reapwindow/internal/usage"
)

type CompareReport struct {
	Left             Header            `json:"left"`
	Right            Header            `json:"right"`
	SpecUnchanged    bool              `json:"spec_unchanged"`
	StageDifferences []StageDifference `json:"stages"`
	Charges          DifferingUsage    `json:"charges"`
}

type StageDifference struct {
	Stage               string           `json:"stage"`
	Match               string           `json:"match"`
	LeftState           stages.Status    `json:"left_state,omitempty"`
	RightState          stages.Status    `json:"right_state,omitempty"`
	SameWaitDisposition bool             `json:"same_wait_disposition"`
	SamePolicy          bool             `json:"same_policy"`
	Stdout              StreamDifference `json:"stdout"`
	Stderr              StreamDifference `json:"stderr"`
	Usage               DifferingUsage   `json:"usage"`
}

type StreamDifference struct {
	Comparable    bool  `json:"comparable"`
	SameDigest    bool  `json:"same_digest"`
	SameLength    bool  `json:"same_length"`
	LeftComplete  bool  `json:"left_complete"`
	RightComplete bool  `json:"right_complete"`
	LeftBytes     int64 `json:"left_bytes"`
	RightBytes    int64 `json:"right_bytes"`
}

type DifferingUsage struct {
	CPU    Increase `json:"cpu_ns"`
	Read   Increase `json:"read_bytes"`
	Write  Increase `json:"write_bytes"`
	Charge Increase `json:"charge_units"`
}

type Increase struct {
	Comparable bool   `json:"comparable"`
	Direction  string `json:"direction,omitempty"`
	By         uint64 `json:"by"`
}

func Compare(left, right Receipt) CompareReport {
	report := CompareReport{
		Left: left.Header(), Right: right.Header(),
		SpecUnchanged:    left.Admission.InputHash == right.Admission.InputHash,
		StageDifferences: make([]StageDifference, 0, max(len(left.Stages), len(right.Stages))),
		Charges:          compareTotals(left.Totals, right.Totals),
	}
	perKey := make(map[string]StageLine, len(right.Stages))
	for _, item := range right.Stages {
		perKey[item.Outcome.Key] = item
	}
	for _, item := range left.Stages {
		key := item.Outcome.Key
		other, ok := perKey[key]
		if !ok {
			report.StageDifferences = append(report.StageDifferences, StageDifference{
				Stage: key, Match: "left", LeftState: item.Outcome.Status,
			})
			continue
		}
		delete(perKey, key)
		report.StageDifferences = append(report.StageDifferences, compareStage(item, other))
	}
	for _, item := range perKey {
		report.StageDifferences = append(report.StageDifferences, StageDifference{
			Stage: item.Outcome.Key, Match: "right", RightState: item.Outcome.Status,
		})
	}
	slices.SortFunc(report.StageDifferences, func(a, b StageDifference) int {
		return cmp.Compare(a.Stage, b.Stage)
	})
	return report
}

func compareStage(left, right StageLine) StageDifference {
	var a, b usage.Totals
	a.Apply(left.Usage, left.Charge)
	b.Apply(right.Usage, right.Charge)

	return StageDifference{
		Stage: left.Outcome.Key, Match: "both",
		LeftState: left.Outcome.Status, RightState: right.Outcome.Status,
		SameWaitDisposition: sameWait(left.Outcome, right.Outcome),
		SamePolicy:          left.Charge.PolicyVersion == right.Charge.PolicyVersion,
		Stdout:              compareStreams(left.Output.Stdout, right.Output.Stdout),
		Stderr:              compareStreams(left.Output.Stderr, right.Output.Stderr),
		Usage:               compareTotals(a, b),
	}
}

func sameWait(a, b stages.Outcome) bool {
	if a.Exit == nil || b.Exit == nil {
		return a.Exit == nil && b.Exit == nil && a.Status == b.Status
	}
	return a.Exit.Code == b.Exit.Code && a.Exit.Signal == b.Exit.Signal && a.Exit.WaitError == b.Exit.WaitError
}

func compareStreams(a, b drain.Snapshot) StreamDifference {
	comparable := a.SHA256 != "" && b.SHA256 != "" && a.EOF && b.EOF
	return StreamDifference{
		Comparable:   comparable,
		SameDigest:   comparable && a.SHA256 == b.SHA256,
		SameLength:   comparable && a.Bytes == b.Bytes,
		LeftComplete: a.EOF, RightComplete: b.EOF,
		LeftBytes: a.Bytes, RightBytes: b.Bytes,
	}
}

func compareTotals(a, b usage.Totals) DifferingUsage {
	hasCPU := a.WithCPU > 0 && a.WithCPU == b.WithCPU
	hasIO := a.WithIO > 0 && a.WithIO == b.WithIO
	return DifferingUsage{
		CPU:    compareUnsigned(a.UserNS+a.SystemNS, b.UserNS+b.SystemNS, hasCPU),
		Read:   compareUnsigned(a.ReadBytes, b.ReadBytes, hasIO),
		Write:  compareUnsigned(a.WriteBytes, b.WriteBytes, hasIO),
		Charge: compareUnsigned(a.ChargedUnits, b.ChargedUnits, true),
	}
}

func compareUnsigned(a, b uint64, comparable bool) Increase {
	if !comparable {
		return Increase{}
	}
	switch {
	case a < b:
		return Increase{Comparable: true, Direction: "higher", By: b - a}
	case a > b:
		return Increase{Comparable: true, Direction: "lower", By: a - b}
	default:
		return Increase{Comparable: true, Direction: "same"}
	}
}
