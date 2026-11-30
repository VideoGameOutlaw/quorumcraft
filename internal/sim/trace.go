package sim

import (
	"encoding/json"
	"os"
)

// Trace is the serialisable record of one simulation, consumed by the visual
// debugger.
type Trace struct {
	Name        string       `json:"name"`
	Description string       `json:"description"`
	Seed        int64        `json:"seed"`
	DefaultTick int64        `json:"defaultTick"`
	Nodes       []NodeInfo   `json:"nodes"`
	Frames      []Frame      `json:"frames"`
	Messages    []MsgEvent   `json:"messages"`
	Faults      []FaultEvent `json:"faults"`
	Ops         []OpEvent    `json:"ops"`
	Violations  []string     `json:"violations,omitempty"`
}

// NodeInfo names a simulated node.
type NodeInfo struct {
	ID      int  `json:"id"`
	Learner bool `json:"learner"`
}

// EntryView is a compact log entry summary for the timeline.
type EntryView struct {
	Term int64  `json:"term"`
	Type string `json:"type"`
	Data string `json:"data"`
}

// NodeView is a node's complete state at one tick.
type NodeView struct {
	ID       int         `json:"id"`
	Role     string      `json:"role"`
	Term     int64       `json:"term"`
	Commit   int64       `json:"commit"`
	Applied  int64       `json:"applied"`
	VotedFor int         `json:"votedFor"`
	Leader   int         `json:"leader"`
	Alive    bool        `json:"alive"`
	Base     int64       `json:"base"`
	Log      []EntryView `json:"log"`
}

// Frame is all node states at one logical tick.
type Frame struct {
	T     int64      `json:"t"`
	Nodes []NodeView `json:"nodes"`
}

// MsgEvent is one message in flight or dropped.
type MsgEvent struct {
	T       int64  `json:"t"`
	Deliver int64  `json:"deliver"`
	From    int    `json:"from"`
	To      int    `json:"to"`
	Kind    string `json:"kind"`
	Term    int64  `json:"term"`
	Entries int    `json:"entries"`
	Dropped bool   `json:"dropped"`
	Note    string `json:"note,omitempty"`
}

// FaultEvent is a crash, restart, partition or heal.
type FaultEvent struct {
	T     int64  `json:"t"`
	Kind  string `json:"kind"`
	Node  int    `json:"node,omitempty"`
	Nodes []int  `json:"nodes,omitempty"`
	Note  string `json:"note,omitempty"`
}

// OpEvent is a client operation invocation or completion.
type OpEvent struct {
	T      int64  `json:"t"`
	Client int    `json:"client"`
	Kind   string `json:"kind"`
	Key    string `json:"key"`
	Value  string `json:"value"`
	Done   bool   `json:"done"`
	OK     bool   `json:"ok"`
	Result string `json:"result,omitempty"`
}

// SaveTrace writes a trace as indented JSON.
func SaveTrace(t *Trace, path string) error {
	b, err := json.MarshalIndent(t, "", "  ")
	if err != nil {
		return err
	}
	return os.WriteFile(path, b, 0o644)
}

// LoadTrace reads a trace from disk.
func LoadTrace(path string) (*Trace, error) {
	b, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	var t Trace
	if err := json.Unmarshal(b, &t); err != nil {
		return nil, err
	}
	return &t, nil
}
