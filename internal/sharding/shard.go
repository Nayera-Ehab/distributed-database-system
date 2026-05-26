// Package sharding handles data distribution across slave nodes.
// The master holds all data; slaves receive their assigned shard only.
package sharding

import (
	"fmt"
	"strings"
	"sync"

	"distributed-db/internal/storage"
)

// Strategy defines how data is partitioned
type Strategy string

const (
	StrategyValue  Strategy = "value"  // each unique value → one node
	StrategyRange  Strategy = "range"  // split by alphabetical/numeric range
	StrategyRound  Strategy = "round"  // round-robin across nodes
)

// ShardConfig defines one sharding configuration
type ShardConfig struct {
	Database string   `json:"database"`
	Table    string   `json:"table"`
	Column   string   `json:"column"`
	Strategy Strategy `json:"strategy"`
	// Value mapping: node_id → list of values it owns
	ValueMap map[string][]string `json:"value_map,omitempty"`
}

// Manager manages shard configurations and assignments
type Manager struct {
	mu      sync.RWMutex
	configs map[string]*ShardConfig // key: "db.table"
}

// New creates a new sharding manager
func New() *Manager {
	return &Manager{configs: make(map[string]*ShardConfig)}
}

// Configure sets up a shard configuration for a table
func (m *Manager) Configure(cfg *ShardConfig) {
	m.mu.Lock()
	defer m.mu.Unlock()
	key := cfg.Database + "." + cfg.Table
	m.configs[key] = cfg
}

// GetConfig returns the shard config for a table
func (m *Manager) GetConfig(database, table string) (*ShardConfig, bool) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	cfg, ok := m.configs[database+"."+table]
	return cfg, ok
}

// ListConfigs returns all shard configurations
func (m *Manager) ListConfigs() []*ShardConfig {
	m.mu.RLock()
	defer m.mu.RUnlock()
	list := make([]*ShardConfig, 0, len(m.configs))
	for _, v := range m.configs {
		list = append(list, v)
	}
	return list
}

// RemoveConfig removes a shard configuration
func (m *Manager) RemoveConfig(database, table string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	delete(m.configs, database+"."+table)
}

// AssignRecord determines which node a record belongs to
// Returns node ID or "" if no sharding configured
func (m *Manager) AssignRecord(database, table string, record storage.Record, nodes []string) string {
	cfg, ok := m.GetConfig(database, table)
	if !ok || len(nodes) == 0 {
		return ""
	}

	val := fmt.Sprintf("%v", record.Data[cfg.Column])

	switch cfg.Strategy {

	case StrategyValue:
		// Explicit value → node mapping
		if cfg.ValueMap != nil {
			for nodeID, values := range cfg.ValueMap {
				for _, v := range values {
					if strings.EqualFold(v, val) {
						return nodeID
					}
				}
			}
		}
		// Fallback: hash by value
		idx := hashString(val) % len(nodes)
		return nodes[idx]

	case StrategyRound:
		// Round-robin based on record ID hash
		idx := hashString(record.ID) % len(nodes)
		return nodes[idx]

	case StrategyRange:
		// Alphabetical range split
		if len(val) == 0 {
			return nodes[0]
		}
		c := strings.ToLower(val)[0]
		rangeSize := 26.0 / float64(len(nodes))
		idx := int(float64(c-'a') / rangeSize)
		if idx >= len(nodes) {
			idx = len(nodes) - 1
		}
		if idx < 0 {
			idx = 0
		}
		return nodes[idx]
	}

	return nodes[0]
}

// PartitionRecords splits records among nodes according to shard config.
// Returns map[nodeID][]Record
func (m *Manager) PartitionRecords(
	database, table string,
	records []storage.Record,
	nodes []string,
) map[string][]storage.Record {

	result := make(map[string][]storage.Record)
	for _, n := range nodes {
		result[n] = []storage.Record{}
	}

	_, ok := m.GetConfig(database, table)
	if !ok || len(nodes) == 0 {
		// No sharding — give everything to first node (master)
		if len(nodes) > 0 {
			result[nodes[0]] = records
		}
		return result
	}

	for _, rec := range records {
		nodeID := m.AssignRecord(database, table, rec, nodes)
		result[nodeID] = append(result[nodeID], rec)
	}
	return result
}

// SummaryStats returns stats about shard distribution
func (m *Manager) SummaryStats(
	database, table string,
	records []storage.Record,
	nodes []string,
) map[string]int {

	partitions := m.PartitionRecords(database, table, records, nodes)
	stats := make(map[string]int)
	for nodeID, recs := range partitions {
		stats[nodeID] = len(recs)
	}
	return stats
}

// hashString returns a simple hash of a string
func hashString(s string) int {
	h := 0
	for _, c := range s {
		h = h*31 + int(c)
	}
	if h < 0 {
		h = -h
	}
	return h
}
