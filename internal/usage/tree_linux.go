package usage

import (
	"errors"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"time"
)

type Member struct {
	Identity Identity `json:"identity"`
	State    string   `json:"state"`
	UserNS   uint64   `json:"user_ns"`
	SystemNS uint64   `json:"system_ns"`
	RSSBytes uint64   `json:"rss_bytes"`
	Role     string   `json:"role"`
}

type Group struct {
	ID            int      `json:"id"`
	Members       []Member `json:"members"`
	LeaderPresent bool     `json:"leader_present"`
}

type Survey struct {
	At          time.Time `json:"at"`
	Groups      []Group   `json:"groups"`
	Visited     int       `json:"visited"`
	Disappeared int       `json:"disappeared"`
	Denied      int       `json:"denied"`
	Unreadable  int       `json:"unreadable"`
}

// SurveyGroups is a diagnostic snapshot. It never feeds settlement. A
// reparented process can still appear with the original process group.
func (p Proc) SurveyGroups(roots []int) (Survey, error) {
	result := Survey{At: time.Now().UTC(), Groups: make([]Group, 0, len(roots))}
	groups := make(map[int]int, len(roots))
	for _, root := range roots {
		if root < 1 {
			return result, errors.New("invalid process group")
		}
		if _, exists := groups[root]; exists {
			continue
		}
		groups[root] = len(result.Groups)
		result.Groups = append(result.Groups, Group{
			ID: root, Members: make([]Member, 0, 2),
		})
	}

	if len(groups) == 0 {
		return result, nil
	}
	entries, err := os.ReadDir(p.root)
	if err != nil {
		return result, err
	}
	for _, entry := range entries {
		if !entry.IsDir() {
			continue
		}
		pid, err := strconv.Atoi(entry.Name())
		if err != nil || pid < 1 {
			continue
		}
		result.Visited++
		sample, err := p.stat(filepath.Join(p.root, entry.Name()))
		if err != nil {
			switch {
			case errors.Is(err, os.ErrNotExist):
				result.Disappeared++
			case errors.Is(err, os.ErrPermission):
				result.Denied++
			default:
				result.Unreadable++
			}
			continue
		}
		if i, wanted := groups[sample.Identity.Group]; wanted {
			g := &result.Groups[i]
			member := Member{
				Identity: sample.Identity, State: sample.State, UserNS: sample.UserNS,
				SystemNS: sample.SystemNS, RSSBytes: sample.RSSBytes, Role: "member",
			}
			if sample.Identity.PID == g.ID {
				g.LeaderPresent = true
				member.Role = "leader"
			}
			g.Members = append(g.Members, member)
		}
	}

	for i := range result.Groups {
		g := &result.Groups[i]
		slices.SortFunc(g.Members, func(a, b Member) int {
			return a.Identity.PID - b.Identity.PID
		})
	}
	return result, nil
}

type IOState struct {
	Known             bool       `json:"known"`
	SampleTime        *time.Time `json:"sample_time,omitempty"`
	PID               int        `json:"pid"`
	Origin            string     `json:"origin"`
	ReadBytes         uint64     `json:"read_bytes"`
	WriteBytes        uint64     `json:"write_bytes"`
	ReadBasis         Basis      `json:"read_basis"`
	WriteBasis        Basis      `json:"write_basis"`
	CharactersRead    uint64     `json:"rchar"`
	CharactersWritten uint64     `json:"wchar"`
	ReadCalls         uint64     `json:"syscr"`
	WriteCalls        uint64     `json:"syscw"`
	WaitBlocksIn      int64      `json:"wait_blocks_in"`
	WaitBlocksOut     int64      `json:"wait_blocks_out"`
}

func (r Reading) ExplainIO() IOState {
	_, read, write := r.Evidence()
	result := IOState{
		PID: r.Identity.PID, Origin: r.IOOrigin,
		ReadBytes: r.ReadBytes, WriteBytes: r.WriteBytes,
		ReadBasis: read, WriteBasis: write,
		WaitBlocksIn: r.BlockIn, WaitBlocksOut: r.BlockOut,
	}
	if r.Last != nil && r.Last.IO != nil {
		sample := r.Last
		result.SampleTime = &sample.At
		result.CharactersRead = sample.IO.CharactersRead
		result.CharactersWritten = sample.IO.CharactersWritten
		result.ReadCalls = sample.IO.ReadCalls
		result.WriteCalls = sample.IO.WriteCalls
		result.Known = true
	}
	return result
}
