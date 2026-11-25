// Package stages owns job specifications, graph validation and stage outcomes.
package stages

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"regexp"
	"slices"
	"strings"

	"reapwindow/internal/launch"
)

const (
	MaxStages        = 32
	MaxParallel      = 32
	MaxTimeoutMS     = 30000
	DefaultTimeoutMS = 16000
)

var keyPattern = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9_.-]{0,47}$`)

func ValidKey(value string) bool {
	return keyPattern.MatchString(value)
}

type Spec struct {
	Name        string            `json:"name"`
	Labels      map[string]string `json:"labels,omitempty"`
	Parallel    int               `json:"parallel,omitempty"`
	FailureMode string            `json:"failure_mode,omitempty"`
	RequestKey  string            `json:"request_key,omitempty"`
	Stages      []Stage           `json:"stages"`
}

type Stage struct {
	Key       string        `json:"key"`
	Recipe    launch.Recipe `json:"recipe"`
	DependsOn []string      `json:"depends_on,omitempty"`
	InputFrom string        `json:"input_from,omitempty"`
	TimeoutMS int           `json:"timeout_ms,omitempty"`
}

func Normalize(spec Spec) (Spec, error) {
	if !ValidKey(spec.Name) {
		return Spec{}, errors.New("name must be a valid key")
	}
	if len(spec.Stages) == 0 || len(spec.Stages) > MaxStages {
		return Spec{}, fmt.Errorf("pipeline must contain between 1 and %d stages", MaxStages)
	}
	if spec.RequestKey != "" && !ValidKey(spec.RequestKey) {
		return Spec{}, errors.New("invalid request_key")
	}
	if spec.Parallel == 0 {
		spec.Parallel = min(4, len(spec.Stages))
	}
	if spec.Parallel < 1 || spec.Parallel > MaxParallel {
		return Spec{}, fmt.Errorf("parallel must be between 1 and %d", MaxParallel)
	}
	if spec.FailureMode == "" {
		spec.FailureMode = "continue"
	}
	if spec.FailureMode != "continue" && spec.FailureMode != "stop" {
		return Spec{}, errors.New("invalid failure_mode")
	}

	if len(spec.Labels) > 12 {
		return Spec{}, errors.New("at most 12 labels are allowed")
	}
	labels := make(map[string]string, len(spec.Labels))
	for k, v := range spec.Labels {
		if !ValidKey(k) || !ValidKey(v) {
			return Spec{}, errors.New("labels require valid keys and values")
		}
		labels[k] = v
	}
	spec.Labels = labels

	spec.Stages = slices.Clone(spec.Stages)
	keys := make(map[string]int, len(spec.Stages))
	for i, stage := range spec.Stages {
		clean, err := normalizeStage(stage)
		if err != nil {
			return Spec{}, fmt.Errorf("stage %d: %w", i+1, err)
		}
		if _, exists := keys[stage.Key]; exists {
			return Spec{}, fmt.Errorf("repeated stage key %s", stage.Key)
		}
		keys[stage.Key] = i
		spec.Stages[i] = clean
	}
	for _, stage := range spec.Stages {
		for _, dep := range stage.DependsOn {
			if _, ok := keys[dep]; !ok {
				return Spec{}, fmt.Errorf("stage %s: unknown predecessor %s", stage.Key, dep)
			}
		}
	}
	if err := checkDAG(spec.Stages, keys); err != nil {
		return Spec{}, err
	}
	return spec, nil
}

func normalizeStage(stage Stage) (Stage, error) {
	if !ValidKey(stage.Key) {
		return Stage{}, errors.New("invalid key")
	}
	if err := stage.Recipe.Validate(); err != nil {
		return Stage{}, err
	}
	if stage.TimeoutMS == 0 {
		stage.TimeoutMS = DefaultTimeoutMS
	}
	if stage.TimeoutMS < 10 || stage.TimeoutMS > MaxTimeoutMS {
		return Stage{}, fmt.Errorf("timeout_ms must be between 10 and %d", MaxTimeoutMS)
	}
	stage.DependsOn = slices.Clone(stage.DependsOn)
	slices.Sort(stage.DependsOn)
	for i, dep := range stage.DependsOn {
		if dep == stage.Key {
			return Stage{}, errors.New("stage cannot depend on itself")
		}
		if i > 0 && dep == stage.DependsOn[i-1] {
			return Stage{}, fmt.Errorf("repeated predecessor %s", dep)
		}
	}
	if stage.InputFrom != "" {
		if !stage.Recipe.UsesInput() {
			return Stage{}, errors.New("input_from requires consume or relay worker")
		}
		if !slices.Contains(stage.DependsOn, stage.InputFrom) {
			return Stage{}, errors.New("input_from must be a direct predecessor")
		}
	}
	return stage, nil
}

func checkDAG(list []Stage, keys map[string]int) error {
	waiting := make([]int, len(list))
	followers := make([][]int, len(list))
	ready := make([]int, 0, len(list))
	for i, stage := range list {
		waiting[i] = len(stage.DependsOn)
		if waiting[i] == 0 {
			ready = append(ready, i)
		}
		for _, key := range stage.DependsOn {
			parent := keys[key]
			followers[parent] = append(followers[parent], i)
		}
	}
	for i := 0; i < len(ready); i++ {
		for _, follower := range followers[ready[i]] {
			waiting[follower]--
			if waiting[follower] == 0 {
				ready = append(ready, follower)
			}
		}
	}
	if len(ready) != len(list) {
		return errors.New("stage dependencies contain a cycle")
	}
	return nil
}

// Fingerprint identifies the normalized input, including user-visible ordering.
func (s Spec) Fingerprint() string {
	data, _ := json.Marshal(s)
	sum := sha256.Sum256(data)
	return hex.EncodeToString(sum[:])
}

type Selector struct {
	Name  string
	Label string
	Value string
}

func (s Selector) Match(spec Spec) bool {
	if s.Name != "" && spec.Name != s.Name {
		return false
	}
	if s.Label == "" {
		return true
	}
	return spec.Labels[s.Label] == s.Value
}

func ParseSelector(name, label string) (Selector, error) {
	if name != "" && !ValidKey(name) {
		return Selector{}, errors.New("invalid name selector")
	}
	s := Selector{Name: name}
	if label != "" {
		key, value, ok := strings.Cut(label, "=")
		if !ok || !ValidKey(key) || !ValidKey(value) {
			return Selector{}, errors.New("expected a label in key=value form")
		}
		s.Label, s.Value = key, value
	}
	return s, nil
}
