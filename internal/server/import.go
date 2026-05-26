// import.go — CSV / SQL bulk import endpoint
// POST /import   multipart or JSON
// Supports:
//   - CSV upload → auto-detect columns, insert all rows
//   - SQL file   → execute each INSERT / CREATE statement
//   - JSON array → bulk insert
// Sharding-aware: after import the master sends shard snapshots to slaves.
package server

import (
	"encoding/csv"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"

	"distributed-db/internal/query"
	"distributed-db/internal/replication"
	"distributed-db/internal/storage"
)

// RegisterImportRoutes mounts the import endpoint on the given mux
func RegisterImportRoutes(mux *http.ServeMux, n *Node) {
	mux.HandleFunc("/import", func(w http.ResponseWriter, r *http.Request) {
		setCORS(w)
		if r.Method == http.MethodOptions { return }
		if r.Method != http.MethodPost {
			http.Error(w, "POST only", http.StatusMethodNotAllowed)
			return
		}
		n.handleImport(w, r)
	})
}

type importResult struct {
	Success   bool     `json:"success"`
	Message   string   `json:"message"`
	Inserted  int      `json:"inserted"`
	Skipped   int      `json:"skipped"`
	Errors    []string `json:"errors,omitempty"`
	Database  string   `json:"database"`
	Table     string   `json:"table"`
	Duration  string   `json:"duration"`
}

func (n *Node) handleImport(w http.ResponseWriter, r *http.Request) {
	t0 := time.Now()

	// Try JSON body first
	ct := r.Header.Get("Content-Type")
	if strings.HasPrefix(ct, "application/json") {
		n.importJSON(w, r, t0)
		return
	}

	// Multipart form upload
	if err := r.ParseMultipartForm(64 << 20); err != nil {
		writeError(w, "cannot parse form: "+err.Error())
		return
	}

	db    := r.FormValue("database")
	table := r.FormValue("table")
	ftype := strings.ToLower(r.FormValue("type")) // csv, sql, json

	file, header, err := r.FormFile("file")
	if err != nil {
		writeError(w, "no file uploaded: "+err.Error())
		return
	}
	defer file.Close()

	data, err := io.ReadAll(file)
	if err != nil {
		writeError(w, "cannot read file: "+err.Error())
		return
	}

	// Auto-detect type from extension
	if ftype == "" {
		name := strings.ToLower(header.Filename)
		switch {
		case strings.HasSuffix(name, ".csv"):
			ftype = "csv"
		case strings.HasSuffix(name, ".sql"):
			ftype = "sql"
		case strings.HasSuffix(name, ".json"):
			ftype = "json"
		default:
			writeError(w, "unknown file type — specify type=csv|sql|json")
			return
		}
	}

	var res importResult
	switch ftype {
	case "csv":
		res = n.importCSV(db, table, string(data), t0)
	case "sql":
		res = n.importSQL(string(data), t0)
	case "json":
		res = n.importJSONData(db, table, data, t0)
	default:
		writeError(w, "unsupported type: "+ftype)
		return
	}

	// After bulk import, push shard snapshots to all slaves
	if res.Success && res.Inserted > 0 && n.Repl != nil && res.Database != "" {
		go func(dbName string) {
			for _, s := range n.Repl.ListSlaves() {
				if !s.Alive { continue }
				if err := n.Repl.SendFullSnapshot(s.Address, s.ID, dbName); err != nil {
					n.Log.Error("post-import snapshot to "+s.ID+": "+err.Error())
				}
			}
			n.Log.Repl(fmt.Sprintf("Post-import reshard complete for db=%s (%d records)", dbName, res.Inserted))
		}(res.Database)
	}

	n.Log.Info(fmt.Sprintf("Import %s.%s: inserted=%d skipped=%d errors=%d in %s",
		res.Database, res.Table, res.Inserted, res.Skipped, len(res.Errors), res.Duration))

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(res)
}

// ── CSV Import ────────────────────────────────────────────────────────────────
func (n *Node) importCSV(dbName, tableName, content string, t0 time.Time) importResult {
	res := importResult{Database: dbName, Table: tableName}

	reader := csv.NewReader(strings.NewReader(content))
	reader.LazyQuotes = true
	reader.TrimLeadingSpace = true

	// Read header row
	headers, err := reader.Read()
	if err != nil {
		res.Message = "cannot read CSV header: " + err.Error()
		return res
	}
	for i, h := range headers {
		headers[i] = strings.TrimSpace(h)
	}

	// Auto-create DB/table if needed
	if dbName != "" && tableName != "" {
		_ = n.Engine.CreateDatabase(dbName)
		cols := make([]storage.Column, len(headers))
		for i, h := range headers {
			cols[i] = storage.Column{Name: h, Type: storage.TypeString}
		}
		_ = n.Engine.CreateTable(dbName, tableName, cols)
	}

	// Read all rows
	rows, err := reader.ReadAll()
	if err != nil {
		res.Message = "CSV read error: " + err.Error()
		return res
	}

	for rowNum, row := range rows {
		if len(row) == 0 { continue }
		data := make(map[string]interface{})
		for i, h := range headers {
			if i < len(row) {
				data[h] = strings.TrimSpace(row[i])
			} else {
				data[h] = ""
			}
		}
		_, err := n.Engine.Insert(dbName, tableName, data)
		if err != nil {
			res.Skipped++
			if len(res.Errors) < 10 {
				res.Errors = append(res.Errors, fmt.Sprintf("row %d: %v", rowNum+2, err))
			}
		} else {
			res.Inserted++
			// Replicate each insert (with shard routing)
			if n.Repl != nil {
				// We'll do a bulk reshard at the end instead
			}
		}
	}

	res.Success = true
	res.Duration = time.Since(t0).String()
	res.Message = fmt.Sprintf("Imported %d rows into %s.%s (%d skipped)", res.Inserted, dbName, tableName, res.Skipped)

	// Notify replication layer about schema change
	if n.Repl != nil {
		n.Repl.Enqueue(replication.Operation{
			Type:     replication.OpCreateDB,
			Database: dbName,
		})
	}

	return res
}

// ── SQL Import ────────────────────────────────────────────────────────────────
func (n *Node) importSQL(content string, t0 time.Time) importResult {
	res := importResult{}

	// Split on semicolons, clean up
	stmts := splitSQL(content)
	var lastDB, lastTable string

	for _, stmt := range stmts {
		stmt = strings.TrimSpace(stmt)
		if stmt == "" || strings.HasPrefix(stmt, "--") { continue }

		parsed, err := query.Parse(stmt)
		if err != nil {
			res.Skipped++
			if len(res.Errors) < 20 {
				res.Errors = append(res.Errors, "parse: "+err.Error()+": "+stmt[:min2(60, len(stmt))])
			}
			continue
		}

		result := n.Executor.Execute(parsed)
		if result.Success {
			res.Inserted++
			if parsed.Database != "" { lastDB = parsed.Database }
			if parsed.Table != ""    { lastTable = parsed.Table }
			// Replicate DDL and writes
			if n.Repl != nil {
				go n.replicateWrite(parsed, result)
			}
		} else {
			// Only count real errors, not "already exists"
			if !strings.Contains(result.Message, "already exists") {
				res.Skipped++
				if len(res.Errors) < 20 {
					res.Errors = append(res.Errors, result.Message+": "+stmt[:min2(60, len(stmt))])
				}
			} else {
				res.Skipped++
			}
		}
	}

	res.Success = true
	res.Database = lastDB
	res.Table = lastTable
	res.Duration = time.Since(t0).String()
	res.Message = fmt.Sprintf("Executed %d statements (%d skipped)", res.Inserted, res.Skipped)
	return res
}

// ── JSON Import ───────────────────────────────────────────────────────────────
func (n *Node) importJSONData(dbName, tableName string, data []byte, t0 time.Time) importResult {
	res := importResult{Database: dbName, Table: tableName}

	var records []map[string]interface{}
	if err := json.Unmarshal(data, &records); err != nil {
		res.Message = "JSON parse error: " + err.Error()
		return res
	}

	if dbName != "" && tableName != "" && len(records) > 0 {
		_ = n.Engine.CreateDatabase(dbName)
		// Build columns from first record
		var cols []storage.Column
		for k, v := range records[0] {
			t := storage.TypeString
			switch v.(type) {
			case float64: t = storage.TypeFloat
			case bool:    t = storage.TypeBool
			}
			cols = append(cols, storage.Column{Name: k, Type: t})
		}
		_ = n.Engine.CreateTable(dbName, tableName, cols)
	}

	for _, rec := range records {
		_, err := n.Engine.Insert(dbName, tableName, rec)
		if err != nil {
			res.Skipped++
			if len(res.Errors) < 10 {
				res.Errors = append(res.Errors, err.Error())
			}
		} else {
			res.Inserted++
		}
	}

	res.Success = true
	res.Duration = time.Since(t0).String()
	res.Message = fmt.Sprintf("Imported %d records into %s.%s", res.Inserted, dbName, tableName)
	return res
}

// ── JSON body import (no file upload) ────────────────────────────────────────
func (n *Node) importJSON(w http.ResponseWriter, r *http.Request, t0 time.Time) {
	var req struct {
		Database string                   `json:"database"`
		Table    string                   `json:"table"`
		Records  []map[string]interface{} `json:"records"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeError(w, "bad JSON: "+err.Error())
		return
	}
	if req.Database == "" || req.Table == "" {
		writeError(w, "database and table required")
		return
	}
	if len(req.Records) == 0 {
		writeError(w, "records array is empty")
		return
	}

	data, _ := json.Marshal(req.Records)
	res := n.importJSONData(req.Database, req.Table, data, t0)

	// Trigger reshard after bulk JSON import
	if res.Success && res.Inserted > 0 && n.Repl != nil {
		go func() {
			for _, s := range n.Repl.ListSlaves() {
				if !s.Alive { continue }
				n.Repl.SendFullSnapshot(s.Address, s.ID, req.Database)
			}
		}()
	}

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(res)
}

// splitSQL splits a SQL script on semicolons, respecting quoted strings
func splitSQL(content string) []string {
	var stmts []string
	var cur strings.Builder
	inQuote := false
	quoteChar := rune(0)

	for _, ch := range content {
		switch {
		case !inQuote && (ch == '\'' || ch == '"'):
			inQuote = true
			quoteChar = ch
			cur.WriteRune(ch)
		case inQuote && ch == quoteChar:
			inQuote = false
			quoteChar = 0
			cur.WriteRune(ch)
		case !inQuote && ch == ';':
			s := strings.TrimSpace(cur.String())
			if s != "" { stmts = append(stmts, s) }
			cur.Reset()
		default:
			cur.WriteRune(ch)
		}
	}
	if s := strings.TrimSpace(cur.String()); s != "" {
		stmts = append(stmts, s)
	}
	return stmts
}

func min2(a, b int) int {
	if a < b { return a }
	return b
}
