package stages

import "fmt"

type Plan struct {
	Spec                   Spec        `json:"spec"`
	Fingerprint            string      `json:"input_hash"`
	Layers                 [][]string  `json:"layers"`
	Stages                 []StagePlan `json:"stage_plans"`
	SourceStages           []string    `json:"source_stages"`
	SinkStages             []string    `json:"sink_stages"`
	MaterialEdges          int         `json:"material_edges"`
	MaxProcessSlots        int         `json:"max_process_slots"`
	MaxConfiguredTimeoutMS int         `json:"max_configured_timeout_ms"`
	PreviewBudgetBytes     int         `json:"preview_budget_bytes"`
}

type StagePlan struct {
	Key                        string   `json:"key"`
	Layer                      int      `json:"layer"`
	Dependents                 []string `json:"dependents"`
	MaterialRecipients         []string `json:"material_recipients"`
	DirectStdoutBytes          int      `json:"direct_stdout_bytes"`
	DirectStderrBytes          int      `json:"direct_stderr_bytes"`
	DescendantBytes            int      `json:"descendant_bytes"`
	DescendantMayOutliveDirect bool     `json:"descendant_may_outlive_direct"`
	TimeoutMS                  int      `json:"timeout_ms"`
	DirectPacingMS             int      `json:"direct_pacing_ms"`
	LongestTimeoutPathMS       int      `json:"longest_timeout_path_ms"`
}

func PlanPipeline(raw Spec, previewBytes int) (Plan, error) {
	spec, err := Normalize(raw)
	if err != nil {
		return Plan{}, err
	}
	p := Plan{
		Spec: spec, Fingerprint: spec.Fingerprint(),
		Stages: make([]StagePlan, len(spec.Stages)), Layers: make([][]string, 0),
		SourceStages: make([]string, 0), SinkStages: make([]string, 0),
		MaxProcessSlots:    min(len(spec.Stages), spec.Parallel),
		PreviewBudgetBytes: 2 * len(spec.Stages) * previewBytes,
	}
	byKey := make(map[string]int, len(spec.Stages))
	for i, stage := range spec.Stages {
		byKey[stage.Key] = i
		p.Stages[i] = estimateStage(stage)
	}
	for _, stage := range spec.Stages {
		for _, parent := range stage.DependsOn {
			i := byKey[parent]
			p.Stages[i].Dependents = append(p.Stages[i].Dependents, stage.Key)
			if stage.InputFrom == parent {
				p.Stages[i].MaterialRecipients = append(p.Stages[i].MaterialRecipients, stage.Key)
				p.MaterialEdges++
			}
		}
	}

	progress := make([]bool, len(spec.Stages))
	for done := 0; done < len(progress); {
		next, err := readyLayer(spec, byKey, progress)
		if err != nil {
			return Plan{}, err
		}
		keys := make([]string, 0, len(next))
		for _, i := range next {
			stage := spec.Stages[i]
			sp := &p.Stages[i]
			var longestParent int
			for _, parent := range stage.DependsOn {
				longestParent = max(longestParent, p.Stages[byKey[parent]].LongestTimeoutPathMS)
			}
			sp.Layer = len(p.Layers)
			sp.LongestTimeoutPathMS = longestParent + stage.TimeoutMS
			p.MaxConfiguredTimeoutMS = max(p.MaxConfiguredTimeoutMS, sp.LongestTimeoutPathMS)
			progress[i] = true
			done++
			keys = append(keys, stage.Key)
			if sp.Layer == 0 {
				p.SourceStages = append(p.SourceStages, sp.Key)
			}
			if len(sp.Dependents) == 0 {
				p.SinkStages = append(p.SinkStages, sp.Key)
			}
		}
		p.Layers = append(p.Layers, keys)
	}
	return p, nil
}

func readyLayer(spec Spec, byKey map[string]int, progress []bool) ([]int, error) {
	layer := make([]int, 0)
	for i, stage := range spec.Stages {
		if progress[i] {
			continue
		}
		ready := true
		for _, parent := range stage.DependsOn {
			if !progress[byKey[parent]] {
				ready = false
				break
			}
		}
		if ready {
			layer = append(layer, i)
		}
	}
	if len(layer) == 0 {
		return nil, fmt.Errorf("no stage can enter next layer")
	}
	return layer, nil
}

func estimateStage(s Stage) StagePlan {
	r := s.Recipe
	marker := 0
	if r.Marker != "" {
		marker = len(fmt.Sprintf("\nstage:%s:%d\n", r.Marker, r.ExitCode))
	}

	return StagePlan{
		Key: s.Key, Dependents: make([]string, 0), MaterialRecipients: make([]string, 0),
		DirectStdoutBytes: r.StdoutBytes + marker,
		DirectStderrBytes: r.StderrBytes,
		DescendantBytes:   descendantBytes(s), DescendantMayOutliveDirect: r.HasDescendant(),
		TimeoutMS: s.TimeoutMS, DirectPacingMS: pacedTime(s),
	}
}

func descendantBytes(s Stage) int {
	r := s.Recipe
	if !r.HasDescendant() {
		return 0
	}
	n := r.TailBytes + r.TailStderrBytes
	if r.Marker != "" {
		n += len(fmt.Sprintf("\ntail:%s\n", r.Marker))
	}
	return n
}

func pacedTime(s Stage) int {
	r := s.Recipe
	block := r.BlockSize()
	part := func(n int) int {
		if n == 0 {
			return 0
		}
		return (n - 1) / block
	}
	return r.DelayMS + (part(r.StdoutBytes)+part(r.StderrBytes))*r.ChunkDelayMS
}
