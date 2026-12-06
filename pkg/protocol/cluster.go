package protocol

import "time"

const ClusterVersion = "hb.cluster.v1"

type ClusterOperation struct {
	Version string `json:"version"`
	ID      string `json:"id"`
	Origin  Origin `json:"origin"`
	Parent  string `json:"parent,omitempty"`
	Attempt string `json:"attempt,omitempty"`
}
type ClusterNode struct {
	ID             string            `json:"id"`
	Epoch          int64             `json:"epoch"`
	Seen           time.Time         `json:"last_heartbeat"`
	HeartbeatFresh bool              `json:"heartbeat_fresh"`
	Slots          int64             `json:"slots"`
	Providers      []ClusterProvider `json:"providers"`
	Workspaces     []Workspace       `json:"workspaces"`
	Tasks          map[State]int64   `json:"tasks"`
}
type ClusterProvider struct {
	ID           string   `json:"id"`
	Capabilities []string `json:"capabilities"`
}
type ClusterClaim struct {
	Task  string `json:"task"`
	Units int64  `json:"units"`
}
type ClusterPool struct {
	ID       string         `json:"id"`
	Kind     string         `json:"kind"`
	Label    string         `json:"label"`
	Capacity int64          `json:"capacity"`
	Used     int64          `json:"used"`
	Claims   []ClusterClaim `json:"claims"`
}
type ClusterTask struct {
	ID        string    `json:"id"`
	Frontend  string    `json:"frontend"`
	Node      string    `json:"node"`
	Provider  string    `json:"provider"`
	Workspace string    `json:"workspace"`
	State     State     `json:"state"`
	Phase     string    `json:"phase,omitempty"`
	Created   time.Time `json:"created"`
}
type ClusterFrontend struct {
	ID                string          `json:"id"`
	Tasks             map[State]int64 `json:"tasks"`
	PendingDeliveries int64           `json:"pending_deliveries"`
}
type ClusterSnapshot struct {
	Version                string            `json:"version"`
	Revision               int64             `json:"revision"`
	TakenAt                time.Time         `json:"taken_at"`
	HeartbeatWindowSeconds int               `json:"heartbeat_window_seconds"`
	Nodes                  []ClusterNode     `json:"nodes"`
	Pools                  []ClusterPool     `json:"pools"`
	Frontends              []ClusterFrontend `json:"frontends"`
	Tasks                  map[State]int64   `json:"tasks"`
	Active                 []ClusterTask     `json:"active"`
	ActiveTruncated        bool              `json:"active_truncated"`
	Recent                 []ClusterTask     `json:"recent"`
}
