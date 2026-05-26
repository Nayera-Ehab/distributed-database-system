// Package server provides the HTTP API layer for each node.
package server

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"

	"distributed-db/internal/logger"
	"distributed-db/internal/nlp"
	"distributed-db/internal/query"
	"distributed-db/internal/replication"
	"distributed-db/internal/sharding"
	"distributed-db/internal/storage"
)

type Node struct {
	ID         string
	IsMaster   bool
	Address    string
	MasterAddr string
	Engine     *storage.Engine
	Executor   *query.Executor
	Repl       *replication.Manager
	ShardMgr   *sharding.Manager
	NLP        *nlp.Translator
	Log        *logger.Logger
}

func NewNode(id, address string, isMaster bool, engine *storage.Engine, masterAddr string, log *logger.Logger) *Node {
	n := &Node{
		ID:         id,
		IsMaster:   isMaster,
		Address:    address,
		MasterAddr: masterAddr,
		Engine:     engine,
		Executor:   query.NewExecutor(engine, isMaster),
		ShardMgr:   sharding.New(),
		NLP:        nlp.New(),
		Log:        log,
	}
	if isMaster {
		n.Repl = replication.NewManager(id, engine)
		// Wire sharding into replication
		n.Repl.ShardAssign = func(database, table string, rec storage.Record, nodes []string) string {
			return n.ShardMgr.AssignRecord(database, table, rec, nodes)
		}
	}
	return n
}

func (n *Node) RegisterRoutes(mux *http.ServeMux) {
	mux.HandleFunc("/health", n.handleHealth)
	mux.HandleFunc("/query", n.handleQuery)
	mux.HandleFunc("/nlp", n.handleNLP)
	mux.HandleFunc("/nlp/config", n.handleNLPConfig)
	mux.HandleFunc("/replicate", n.handleReplicate)
	mux.HandleFunc("/register", n.handleRegister)
	mux.HandleFunc("/demote", n.handleDemote)
	mux.HandleFunc("/election/vote", n.HandleElectionVote)    // two-phase election
	mux.HandleFunc("/election/result", n.HandleElectionResult) // two-phase election
	mux.HandleFunc("/info", n.handleInfo)
	mux.HandleFunc("/cluster", n.handleCluster)
	mux.HandleFunc("/sharding", n.handleSharding)
	mux.HandleFunc("/sharding/reshard", n.handleReshard)
	mux.HandleFunc("/logs", n.handleLogs)
	mux.HandleFunc("/schema", n.handleSchema)
}

// ── Handlers ─────────────────────────────────────────────────────────────────

func (n *Node) handleHealth(w http.ResponseWriter, r *http.Request) {
	setCORS(w)
	json.NewEncoder(w).Encode(map[string]interface{}{
		"status": "ok", "node_id": n.ID, "is_master": n.IsMaster,
		"time": time.Now().Format(time.RFC3339),
	})
}

// GET /schema — returns full dynamic schema (all databases, tables, columns + row counts)
func (n *Node) handleSchema(w http.ResponseWriter, r *http.Request) {
	setCORS(w)
	schemas := n.Engine.GetAllSchemas()

	// Build enriched schema with row counts
	type TableInfo struct {
		Columns  []storage.Column `json:"columns"`
		RowCount int              `json:"row_count"`
	}
	type DBInfo = map[string]TableInfo

	result := make(map[string]DBInfo)
	for dbName, tables := range schemas {
		result[dbName] = make(DBInfo)
		for tblName, cols := range tables {
			count, _ := n.Engine.CountRecords(dbName, tblName)
			result[dbName][tblName] = TableInfo{Columns: cols, RowCount: count}
		}
	}

	// Also update NLP schema hint
	n.updateNLPSchema(schemas)

	json.NewEncoder(w).Encode(map[string]interface{}{"schema": result})
}

// POST /query — execute a query
func (n *Node) handleQuery(w http.ResponseWriter, r *http.Request) {
	setCORS(w)
	if r.Method == http.MethodOptions {
		return
	}
	if r.Method != http.MethodPost {
		http.Error(w, "POST only", http.StatusMethodNotAllowed)
		return
	}

	var req struct {
		Query    string `json:"query"`
		Page     int    `json:"page"`
		PageSize int    `json:"page_size"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeError(w, "invalid request body: "+err.Error())
		return
	}

	parsed, err := query.Parse(req.Query)
	if err != nil {
		writeError(w, "parse error: "+err.Error())
		return
	}
	if req.Page > 0 {
		parsed.Page = req.Page
	}
	if req.PageSize > 0 {
		parsed.PageSize = req.PageSize
	}

	// Slave write forwarding
	if !n.IsMaster && isWriteQuery(parsed.Type) {
		n.Log.Info(fmt.Sprintf("Forwarding write query to master: %s", req.Query[:min(len(req.Query), 60)]))
		result := n.forwardToMaster(req.Query, req.Page, req.PageSize)
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(result)
		return
	}

	t0 := time.Now()
	result := n.Executor.Execute(parsed)
	ms := time.Since(t0).Milliseconds()
	n.Log.Query(req.Query, result.Message, ms)

	if n.IsMaster && result.Success {
		go n.replicateWrite(parsed, result)
	}

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(result)
}

// POST /nlp — natural language → SQL → execute
func (n *Node) handleNLP(w http.ResponseWriter, r *http.Request) {
	setCORS(w)
	if r.Method == http.MethodOptions {
		return
	}

	var req struct {
		Text     string `json:"text"`
		Execute  bool   `json:"execute"`
		Page     int    `json:"page"`
		PageSize int    `json:"page_size"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeError(w, "bad body")
		return
	}

	// Update NLP schema before translation
	schemas := n.Engine.GetAllSchemas()
	n.updateNLPSchema(schemas)

	translation := n.NLP.Translate(req.Text)
	n.Log.NLPLog(req.Text, translation.Query)

	resp := map[string]interface{}{
		"input":       translation.Input,
		"query":       translation.Query,
		"confidence":  translation.Confidence,
		"explanation": translation.Explanation,
		"blocked":     translation.Blocked,
		"engine":      translation.Engine,
	}

	if req.Execute && translation.Query != "" && !translation.Blocked {
		parsed, err := query.Parse(translation.Query)
		if err == nil {
			if req.Page > 0 {
				parsed.Page = req.Page
			}
			if req.PageSize > 0 {
				parsed.PageSize = req.PageSize
			}

			var result *query.QueryResult
			if !n.IsMaster && isWriteQuery(parsed.Type) {
				result = n.forwardToMaster(translation.Query, req.Page, req.PageSize)
			} else {
				result = n.Executor.Execute(parsed)
				if n.IsMaster && result.Success {
					go n.replicateWrite(parsed, result)
				}
			}
			resp["result"] = result
		} else {
			resp["result"] = map[string]interface{}{"success": false, "message": err.Error()}
		}
	}

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(resp)
}

// POST /replicate — receive replicated operation (slaves)
func (n *Node) handleReplicate(w http.ResponseWriter, r *http.Request) {
	setCORS(w)
	if r.Method != http.MethodPost {
		http.Error(w, "POST only", http.StatusMethodNotAllowed)
		return
	}
	var op replication.Operation
	if err := json.NewDecoder(r.Body).Decode(&op); err != nil {
		http.Error(w, "bad body", http.StatusBadRequest)
		return
	}
	if err := n.applyOperation(op); err != nil {
		n.Log.Error("Failed to apply op " + string(op.Type) + ": " + err.Error())
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	n.Log.Repl("Applied op " + string(op.Type) + " on " + op.Database)
	w.WriteHeader(http.StatusOK)
}

// POST /register — slave registers with master
func (n *Node) handleRegister(w http.ResponseWriter, r *http.Request) {
	setCORS(w)
	if !n.IsMaster {
		writeError(w, "only master accepts registrations")
		return
	}
	var req struct {
		ID      string `json:"id"`
		Address string `json:"address"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeError(w, "bad body")
		return
	}
	n.Repl.RegisterSlave(req.ID, req.Address)
	AddPeer(req.Address) // ✅ tell election system about this peer
	n.Log.Info("Slave registered: " + req.ID + " @ " + req.Address)

	// Send shard snapshots to the new slave
	go func() {
		for _, dbName := range n.Engine.ListDatabases() {
			if err := n.Repl.SendFullSnapshot(req.Address, req.ID, dbName); err != nil {
				n.Log.Error("Snapshot to " + req.ID + " failed: " + err.Error())
			}
		}
	}()

	// Reply with peer list so slave can participate in elections
	slaveList := n.Repl.ListSlaves()
	peers := make([]string, 0, len(slaveList))
	for _, s := range slaveList {
		if s.ID != req.ID {
			peers = append(peers, s.Address)
		}
	}
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(map[string]interface{}{
		"status":    "registered",
		"master_id": n.ID,
		"peers":     peers, // ✅ slave uses this to know its peers
	})
}

func (n *Node) handleInfo(w http.ResponseWriter, r *http.Request) {
	setCORS(w)
	dbs := n.Engine.ListDatabases()
	// Expose master_addr so slave UI can update dynamically on role change
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(map[string]interface{}{
		"id":          n.ID,
		"is_master":   n.IsMaster,
		"address":     n.Address,
		"master_addr": n.MasterAddr,
		"databases":   dbs,
	})
}

func (n *Node) handleCluster(w http.ResponseWriter, r *http.Request) {
	setCORS(w)
	if !n.IsMaster {
		writeError(w, "only master has cluster info")
		return
	}
	slaves := n.Repl.ListSlaves()
	json.NewEncoder(w).Encode(map[string]interface{}{
		"master": map[string]interface{}{"id": n.ID, "address": n.Address, "alive": true},
		"slaves": slaves,
	})
}

// GET/POST /sharding — manage shard configurations
func (n *Node) handleSharding(w http.ResponseWriter, r *http.Request) {
	setCORS(w)
	if r.Method == http.MethodOptions {
		return
	}

	if r.Method == http.MethodGet {
		configs := n.ShardMgr.ListConfigs()
		json.NewEncoder(w).Encode(map[string]interface{}{"configs": configs})
		return
	}

	if r.Method == http.MethodPost {
		var cfg sharding.ShardConfig
		if err := json.NewDecoder(r.Body).Decode(&cfg); err != nil {
			writeError(w, "bad body: "+err.Error())
			return
		}

		// ── VALIDATION: must have existing database and table ──
		dbs := n.Engine.ListDatabases()
		if len(dbs) == 0 {
			writeError(w, "No databases found. Import or create a database before configuring sharding.")
			return
		}
		if cfg.Database == "" || cfg.Table == "" {
			writeError(w, "database and table are required for sharding configuration.")
			return
		}
		tables, err := n.Engine.ListTables(cfg.Database)
		if err != nil {
			writeError(w, fmt.Sprintf("Database %q not found: %v", cfg.Database, err))
			return
		}
		tableExists := false
		for _, t := range tables {
			if t == cfg.Table {
				tableExists = true
				break
			}
		}
		if !tableExists {
			writeError(w, fmt.Sprintf("Table %q does not exist in database %q. Available tables: %s",
				cfg.Table, cfg.Database, strings.Join(tables, ", ")))
			return
		}

		// Validate column exists
		if cfg.Column != "" {
			_, err := n.Engine.GetTable(cfg.Database, cfg.Table)
			if err != nil {
				writeError(w, "Table not found: "+err.Error())
				return
			}
		}

		n.ShardMgr.Configure(&cfg)
		n.Log.Shard(fmt.Sprintf("Sharding configured: %s.%s on column '%s' strategy=%s",
			cfg.Database, cfg.Table, cfg.Column, cfg.Strategy))

		// Broadcast shard config to slaves
		if n.IsMaster && n.Repl != nil {
			go n.broadcastShardConfig(&cfg)
			// Re-send shard snapshots to all existing slaves
			go n.reshardAllSlaves(cfg.Database)
		}

		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(map[string]interface{}{
			"success": true,
			"message": fmt.Sprintf("Sharding configured on %s.%s column=%s strategy=%s",
				cfg.Database, cfg.Table, cfg.Column, cfg.Strategy),
		})
	}
}

// POST /sharding/reshard — manually trigger re-distribution to all slaves
func (n *Node) handleReshard(w http.ResponseWriter, r *http.Request) {
	setCORS(w)
	if r.Method == http.MethodOptions {
		return
	}
	if !n.IsMaster {
		writeError(w, "only master can reshard")
		return
	}

	var req struct {
		Database string `json:"database"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeError(w, "bad body")
		return
	}

	dbs := n.Engine.ListDatabases()
	if len(dbs) == 0 {
		writeError(w, "No databases to reshard.")
		return
	}
	if req.Database == "" {
		req.Database = dbs[0]
	}

	go n.reshardAllSlaves(req.Database)
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(map[string]interface{}{
		"success": true,
		"message": fmt.Sprintf("Re-sharding initiated for database %q", req.Database),
	})
}

func (n *Node) handleLogs(w http.ResponseWriter, r *http.Request) {
	setCORS(w)
	json.NewEncoder(w).Encode(map[string]interface{}{
		"node_id": n.ID, "log_path": n.Log.LogPath(),
	})
}

// POST /nlp/config — set NLP keys
func (n *Node) handleNLPConfig(w http.ResponseWriter, r *http.Request) {
	setCORS(w)
	if r.Method == http.MethodOptions {
		return
	}

	if r.Method == http.MethodGet {
		hasClaudeKey := n.NLP.APIKey != ""
		hasGeminiKey := n.NLP.GeminiKey != ""
		masked := func(k string) string {
			if k == "" {
				return ""
			}
			if len(k) > 8 {
				return k[:8] + "••••••••"
			}
			return "••••••••"
		}
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(map[string]interface{}{
			"has_claude_key": hasClaudeKey,
			"has_gemini_key": hasGeminiKey,
			"claude_key":     masked(n.NLP.APIKey),
			"gemini_key":     masked(n.NLP.GeminiKey),
			"active_engine":  n.activeNLPEngine(),
		})
		return
	}

	if r.Method == http.MethodPost {
		var req struct {
			APIKey    string `json:"api_key"`    // Anthropic
			GeminiKey string `json:"gemini_key"` // Gemini free tier
		}
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			writeError(w, "bad body")
			return
		}
		if req.APIKey != "" {
			n.NLP.SetAPIKey(req.APIKey)
		}
		if req.GeminiKey != "" {
			n.NLP.SetGeminiKey(req.GeminiKey)
		}
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(map[string]interface{}{
			"success":       true,
			"active_engine": n.activeNLPEngine(),
		})
		return
	}
}

func (n *Node) activeNLPEngine() string {
	if n.NLP.APIKey != "" {
		return "claude"
	}
	if n.NLP.GeminiKey != "" {
		return "gemini"
	}
	return "rule-based"
}

// ── Write forwarding ──────────────────────────────────────────────────────────

func (n *Node) forwardToMaster(q string, page, pageSize int) *query.QueryResult {
	if n.MasterAddr == "" {
		return &query.QueryResult{Success: false, Message: "no master address configured"}
	}
	body, _ := json.Marshal(map[string]interface{}{
		"query": q, "page": page, "page_size": pageSize,
	})
	client := &http.Client{Timeout: 10 * time.Second}
	resp, err := client.Post(n.MasterAddr+"/query", "application/json", bytes.NewReader(body))
	if err != nil {
		return &query.QueryResult{Success: false, Message: "forward failed: " + err.Error()}
	}
	defer resp.Body.Close()
	data, _ := io.ReadAll(resp.Body)
	var result query.QueryResult
	json.Unmarshal(data, &result)
	result.Message = "[forwarded to master] " + result.Message
	return &result
}

// ── Replication ───────────────────────────────────────────────────────────────

// replicateWrite enqueues the write for broadcast to slaves.
// For INSERT: always includes the RecordID so slaves can deduplicate.
func (n *Node) replicateWrite(q *query.ParsedQuery, result *query.QueryResult) {
	if n.Repl == nil {
		return
	}
	var opType replication.OperationType
	switch q.Type {
	case query.QCreateDB:
		opType = replication.OpCreateDB
	case query.QDropDB:
		opType = replication.OpDropDB
	case query.QCreateTable:
		opType = replication.OpCreateTable
	case query.QDropTable:
		opType = replication.OpDropTable
	case query.QInsert:
		opType = replication.OpInsert
	case query.QUpdate:
		opType = replication.OpUpdate
	case query.QDelete:
		opType = replication.OpDelete
	default:
		return
	}

	op := replication.Operation{
		Type:     opType,
		Database: q.Database,
		Table:    q.Table,
		RecordID: q.RecordID,
		Columns:  q.Columns,
	}

	// For INSERT: get the generated record ID from result meta
	if opType == replication.OpInsert && result != nil && result.Meta != nil {
		if id, ok := result.Meta["id"]; ok {
			op.RecordID = fmt.Sprintf("%v", id)
		}
	}

	if q.Data != nil {
		op.Payload = q.Data
	}
	n.Repl.Enqueue(op)
	n.Log.Repl(fmt.Sprintf("Enqueued %s op for %s.%s", opType, q.Database, q.Table))
}

func (n *Node) applyOperation(op replication.Operation) error {
	switch op.Type {
	case replication.OpSnapshot:
		if op.Snapshot != nil {
			return n.Engine.ApplySnapshot(op.Snapshot)
		}
	case replication.OpCreateDB:
		err := n.Engine.CreateDatabase(op.Database)
		if err != nil && isAlreadyExists(err) {
			return nil
		}
		return err
	case replication.OpDropDB:
		return n.Engine.DropDatabase(op.Database)
	case replication.OpCreateTable:
		err := n.Engine.CreateTable(op.Database, op.Table, op.Columns)
		if err != nil && isAlreadyExists(err) {
			return nil
		}
		return err
	case replication.OpDropTable:
		return n.Engine.DropTable(op.Database, op.Table)
	case replication.OpInsert:
		// Use InsertWithID to prevent duplication
		if op.RecordID != "" {
			return n.Engine.InsertWithID(op.Database, op.Table, op.RecordID, op.Payload)
		}
		_, err := n.Engine.Insert(op.Database, op.Table, op.Payload)
		return err
	case replication.OpUpdate:
		return n.Engine.Update(op.Database, op.Table, op.RecordID, op.Payload)
	case replication.OpDelete:
		return n.Engine.DeleteRecord(op.Database, op.Table, op.RecordID)
	}
	return nil
}

// reshardAllSlaves re-sends shard snapshots to all alive slaves after sharding config change
func (n *Node) reshardAllSlaves(dbName string) {
	if n.Repl == nil {
		return
	}
	slaves := n.Repl.ListSlaves()
	for _, s := range slaves {
		if !s.Alive {
			continue
		}
		if err := n.Repl.SendFullSnapshot(s.Address, s.ID, dbName); err != nil {
			n.Log.Error(fmt.Sprintf("Reshard snapshot to %s failed: %v", s.ID, err))
		} else {
			n.Log.Repl(fmt.Sprintf("Reshard snapshot sent to %s for db=%s", s.ID, dbName))
		}
	}
}

func (n *Node) broadcastShardConfig(cfg *sharding.ShardConfig) {
	if n.Repl == nil {
		return
	}
	slaves := n.Repl.ListSlaves()
	body, _ := json.Marshal(cfg)
	client := &http.Client{Timeout: 5 * time.Second}
	for _, s := range slaves {
		if !s.Alive {
			continue
		}
		resp, err := client.Post(s.Address+"/sharding", "application/json", bytes.NewReader(body))
		if err == nil {
			resp.Body.Close()
		}
	}
}

// updateNLPSchema updates the NLP translator with current database schema
func (n *Node) updateNLPSchema(schemas map[string]map[string][]storage.Column) {
	hint := make(map[string]map[string][]string)
	for db, tables := range schemas {
		hint[db] = make(map[string][]string)
		for tbl, cols := range tables {
			var colNames []string
			for _, c := range cols {
				colNames = append(colNames, c.Name)
			}
			hint[db][tbl] = colNames
		}
	}
	n.NLP.SetSchema(hint)
}

// ── Helpers ───────────────────────────────────────────────────────────────────

func isWriteQuery(t query.QueryType) bool {
	switch t {
	case query.QCreateDB, query.QDropDB, query.QCreateTable,
		query.QDropTable, query.QInsert, query.QUpdate, query.QDelete:
		return true
	}
	return false
}

func isAlreadyExists(err error) bool {
	if err == nil {
		return false
	}
	return strings.Contains(err.Error(), "already exists")
}

func min(a, b int) int {
	if a < b {
		return a
	}
	return b
}


// POST /demote — called by new master to tell this node to step down.
// This is how old master gracefully becomes a slave after re-joining.
// Prevents split-brain: only ONE master at a time.
func (n *Node) handleDemote(w http.ResponseWriter, r *http.Request) {
	setCORS(w)
	if r.Method == http.MethodOptions { return }
	if r.Method != http.MethodPost {
		http.Error(w, "POST only", http.StatusMethodNotAllowed)
		return
	}
	var req struct {
		NewMasterID      string `json:"new_master_id"`
		NewMasterAddress string `json:"new_master_address"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeError(w, "bad body")
		return
	}
	if req.NewMasterID == "" || req.NewMasterAddress == "" {
		writeError(w, "new_master_id and new_master_address required")
		return
	}
	// Run demotion asynchronously so this HTTP response returns immediately
	go n.DemoteToSlave(req.NewMasterID, req.NewMasterAddress)
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(map[string]interface{}{
		"success": true,
		"message": fmt.Sprintf("Node %s will demote to slave and re-register with %s", n.ID, req.NewMasterID),
	})
}

func writeError(w http.ResponseWriter, msg string) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusBadRequest)
	json.NewEncoder(w).Encode(query.QueryResult{Success: false, Message: msg})
}

func setCORS(w http.ResponseWriter) {
	w.Header().Set("Access-Control-Allow-Origin", "*")
	w.Header().Set("Access-Control-Allow-Methods", "GET, POST, OPTIONS")
	w.Header().Set("Access-Control-Allow-Headers", "Content-Type")
	w.Header().Set("Content-Type", "application/json")
}
