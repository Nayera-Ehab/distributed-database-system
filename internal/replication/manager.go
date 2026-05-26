// Package replication handles data synchronization between master and slave nodes.
// KEY DESIGN: Master holds ALL data. Slaves receive ONLY their shard (no duplication).
package replication

import (
	"bytes"
	"encoding/json"
	"fmt"
	"log"
	"net/http"
	"sync"
	"time"

	"distributed-db/internal/storage"
)

type OperationType string

const (
	OpCreateDB    OperationType = "CREATE_DB"
	OpDropDB      OperationType = "DROP_DB"
	OpCreateTable OperationType = "CREATE_TABLE"
	OpDropTable   OperationType = "DROP_TABLE"
	OpInsert      OperationType = "INSERT"
	OpUpdate      OperationType = "UPDATE"
	OpDelete      OperationType = "DELETE"
	OpSnapshot    OperationType = "SNAPSHOT"
	OpShardConfig OperationType = "SHARD_CONFIG"
)

// Operation is the unit of replication sent to slaves.
// For INSERT, the RecordID is always set so slaves can deduplicate.
type Operation struct {
	ID       string                 `json:"id"`
	Type     OperationType          `json:"type"`
	Database string                 `json:"database"`
	Table    string                 `json:"table,omitempty"`
	RecordID string                 `json:"record_id,omitempty"`
	Payload  map[string]interface{} `json:"payload,omitempty"`
	Columns  []storage.Column       `json:"columns,omitempty"`
	Snapshot *storage.Database      `json:"snapshot,omitempty"`
	// ShardedFor: if set, this INSERT is intended only for this node ID (shard routing)
	ShardedFor string    `json:"sharded_for,omitempty"`
	Timestamp  time.Time `json:"timestamp"`
	MasterID   string    `json:"master_id"`
}

type NodeInfo struct {
	ID       string    `json:"id"`
	Address  string    `json:"address"`
	Alive    bool      `json:"alive"`
	LastSeen time.Time `json:"last_seen"`
}

// ShardAssigner is a function that assigns a record to a node.
// Returns "" if no sharding is configured for that table.
type ShardAssigner func(database, table string, rec storage.Record, nodes []string) string

// Manager manages slave nodes and broadcasts operations to them.
type Manager struct {
	mu          sync.RWMutex
	slaves      map[string]*NodeInfo
	masterID    string
	engine      *storage.Engine
	opQueue     chan Operation
	done        chan struct{}
	ShardAssign ShardAssigner // set by server after sharding is configured
}

func NewManager(masterID string, engine *storage.Engine) *Manager {
	m := &Manager{
		slaves:   make(map[string]*NodeInfo),
		masterID: masterID,
		engine:   engine,
		opQueue:  make(chan Operation, 512),
		done:     make(chan struct{}),
	}
	go m.broadcastWorker()
	go m.healthCheckWorker()
	return m
}

func (m *Manager) RegisterSlave(id, address string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.slaves[id] = &NodeInfo{ID: id, Address: address, Alive: true, LastSeen: time.Now()}
	log.Printf("[Replication] Registered slave %s at %s", id, address)
}

func (m *Manager) UnregisterSlave(id string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	delete(m.slaves, id)
}

func (m *Manager) ListSlaves() []NodeInfo {
	m.mu.RLock()
	defer m.mu.RUnlock()
	list := make([]NodeInfo, 0, len(m.slaves))
	for _, s := range m.slaves {
		list = append(list, *s)
	}
	return list
}

func (m *Manager) GetSlaveIDs() []string {
	m.mu.RLock()
	defer m.mu.RUnlock()
	ids := make([]string, 0, len(m.slaves))
	for id := range m.slaves {
		ids = append(ids, id)
	}
	return ids
}

// Enqueue queues a write operation for async broadcast.
// For INSERT operations, sharding is applied: each slave only gets records for its shard.
func (m *Manager) Enqueue(op Operation) {
	op.ID = fmt.Sprintf("%d", time.Now().UnixNano())
	op.Timestamp = time.Now()
	op.MasterID = m.masterID
	m.opQueue <- op
}

// SendFullSnapshot sends the correct shard snapshot to a slave on registration.
// If sharding is configured, the slave only receives its own shard.
// If no sharding, the slave receives the full dataset (backward compat).
func (m *Manager) SendFullSnapshot(slaveAddress, slaveID, dbName string) error {
	var snap *storage.Database
	var err error

	if m.ShardAssign != nil {
		// Get list of all slave IDs for shard assignment
		allNodes := m.GetSlaveIDs()
		snap, err = m.engine.GetSnapshotForShard(dbName, slaveID, func(tableName string, rec storage.Record) string {
			return m.ShardAssign(dbName, tableName, rec, allNodes)
		})
	} else {
		snap, err = m.engine.GetSnapshot(dbName)
	}

	if err != nil {
		return err
	}

	op := Operation{
		ID:        fmt.Sprintf("%d", time.Now().UnixNano()),
		Type:      OpSnapshot,
		Database:  dbName,
		Snapshot:  snap,
		Timestamp: time.Now(),
		MasterID:  m.masterID,
	}
	return m.sendToNode(slaveAddress, op)
}

// ── Internal workers ─────────────────────────────────────────────────────────

func (m *Manager) broadcastWorker() {
	for {
		select {
		case op := <-m.opQueue:
			m.mu.RLock()
			slaves := make([]*NodeInfo, 0, len(m.slaves))
			for _, s := range m.slaves {
				if s.Alive {
					slaves = append(slaves, s)
				}
			}
			m.mu.RUnlock()

			for _, slave := range slaves {
				go func(s *NodeInfo, o Operation) {
					// For INSERT with sharding: only send to the correct slave
					if o.Type == OpInsert && m.ShardAssign != nil && o.Payload != nil {
						allNodes := m.GetSlaveIDs()
						rec := storage.Record{ID: o.RecordID, Data: o.Payload}
						assignedNode := m.ShardAssign(o.Database, o.Table, rec, allNodes)
						// If assigned to a specific node and this isn't it — skip
						if assignedNode != "" && assignedNode != s.ID {
							return
						}
					}

					if err := m.sendToNode(s.Address, o); err != nil {
						log.Printf("[Replication] Failed to send %s to slave %s: %v", o.Type, s.ID, err)
						m.mu.Lock()
						if node, ok := m.slaves[s.ID]; ok {
							node.Alive = false
						}
						m.mu.Unlock()
					} else {
						m.mu.Lock()
						if node, ok := m.slaves[s.ID]; ok {
							node.Alive = true
							node.LastSeen = time.Now()
						}
						m.mu.Unlock()
					}
				}(slave, op)
			}

		case <-m.done:
			return
		}
	}
}

func (m *Manager) healthCheckWorker() {

	ticker := time.NewTicker(5 * time.Second)
	defer ticker.Stop()

	for {
		select {

		case <-ticker.C:

			m.mu.RLock()
			snapshot := make([]*NodeInfo, 0, len(m.slaves))
			for _, s := range m.slaves {
				snapshot = append(snapshot, s)
			}
			m.mu.RUnlock()

			for _, slave := range snapshot {

				go func(s *NodeInfo) {

					client := &http.Client{Timeout: 3 * time.Second}

					resp, err := client.Get(s.Address + "/health")

					if err != nil {
						m.mu.Lock()
						if node, ok := m.slaves[s.ID]; ok {
							node.Alive = false
						}
						m.mu.Unlock()
						return
					}

					if resp != nil {
						defer resp.Body.Close()
					}

					statusOK := resp.StatusCode == http.StatusOK

					m.mu.Lock()
					if node, ok := m.slaves[s.ID]; ok {
						if statusOK {
							node.Alive = true
							node.LastSeen = time.Now()
						} else {
							node.Alive = false
						}
					}
					m.mu.Unlock()
				}(slave)
			}

		case <-m.done:
			return
		}
	}
}
func (m *Manager) sendToNode(address string, op Operation) error {
	body, err := json.Marshal(op)
	if err != nil {
		return err
	}
	client := &http.Client{Timeout: 10 * time.Second}
	resp, err := client.Post(address+"/replicate", "application/json", bytes.NewReader(body))
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("slave returned HTTP %d", resp.StatusCode)
	}
	return nil
}

func (m *Manager) Stop() {
	close(m.done)
}
