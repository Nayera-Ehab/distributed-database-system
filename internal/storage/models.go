// Package storage defines the core data structures and storage engine
// for the distributed database system.
package storage

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"time"
)

type ColumnType string

const (
	TypeString ColumnType = "string"
	TypeInt    ColumnType = "int"
	TypeFloat  ColumnType = "float"
	TypeBool   ColumnType = "bool"
	TypeDate   ColumnType = "date"
)

type Column struct {
	Name       string     `json:"name"`
	Type       ColumnType `json:"type"`
	PrimaryKey bool       `json:"primary_key"`
	NotNull    bool       `json:"not_null"`
	Unique     bool       `json:"unique"`
}

type Record struct {
	ID        string                 `json:"id"`
	Data      map[string]interface{} `json:"data"`
	CreatedAt time.Time              `json:"created_at"`
	UpdatedAt time.Time              `json:"updated_at"`
}

type Table struct {
	Name      string    `json:"name"`
	Columns   []Column  `json:"columns"`
	Records   []Record  `json:"records"`
	CreatedAt time.Time `json:"created_at"`
}

type Database struct {
	Name      string            `json:"name"`
	Tables    map[string]*Table `json:"tables"`
	CreatedAt time.Time         `json:"created_at"`
}

type Engine struct {
	mu        sync.RWMutex
	databases map[string]*Database
	dataDir   string
	nodeID    string
}

func NewEngine(dataDir, nodeID string) (*Engine, error) {
	if err := os.MkdirAll(dataDir, 0755); err != nil {
		return nil, fmt.Errorf("cannot create data dir: %w", err)
	}
	e := &Engine{
		databases: make(map[string]*Database),
		dataDir:   dataDir,
		nodeID:    nodeID,
	}
	if err := e.loadFromDisk(); err != nil {
		return nil, err
	}
	return e, nil
}

func (e *Engine) CreateDatabase(name string) error {
	e.mu.Lock()
	defer e.mu.Unlock()
	if _, exists := e.databases[name]; exists {
		return fmt.Errorf("database %q already exists", name)
	}
	e.databases[name] = &Database{Name: name, Tables: make(map[string]*Table), CreatedAt: time.Now()}
	return e.persistDB(name)
}

func (e *Engine) GetOrCreateDatabase(name string) (*Database, error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	if db, exists := e.databases[name]; exists {
		return db, nil
	}
	db := &Database{Name: name, Tables: make(map[string]*Table), CreatedAt: time.Now()}
	e.databases[name] = db
	return db, e.persistDB(name)
}

func (e *Engine) DropDatabase(name string) error {
	e.mu.Lock()
	defer e.mu.Unlock()
	if _, exists := e.databases[name]; !exists {
		return fmt.Errorf("database %q does not exist", name)
	}
	delete(e.databases, name)
	_ = os.Remove(filepath.Join(e.dataDir, name+".json"))
	return nil
}

func (e *Engine) ListDatabases() []string {
	e.mu.RLock()
	defer e.mu.RUnlock()
	names := make([]string, 0, len(e.databases))
	for n := range e.databases {
		names = append(names, n)
	}
	return names
}

func (e *Engine) CreateTable(dbName, tableName string, columns []Column) error {
	e.mu.Lock()
	defer e.mu.Unlock()
	db, err := e.getDB(dbName)
	if err != nil {
		return err
	}
	if _, exists := db.Tables[tableName]; exists {
		return fmt.Errorf("table %q already exists in database %q", tableName, dbName)
	}
	db.Tables[tableName] = &Table{Name: tableName, Columns: columns, Records: []Record{}, CreatedAt: time.Now()}
	return e.persistDB(dbName)
}

func (e *Engine) DropTable(dbName, tableName string) error {
	e.mu.Lock()
	defer e.mu.Unlock()
	db, err := e.getDB(dbName)
	if err != nil {
		return err
	}
	if _, exists := db.Tables[tableName]; !exists {
		return fmt.Errorf("table %q does not exist", tableName)
	}
	delete(db.Tables, tableName)
	return e.persistDB(dbName)
}

func (e *Engine) ListTables(dbName string) ([]string, error) {
	e.mu.RLock()
	defer e.mu.RUnlock()
	db, err := e.getDB(dbName)
	if err != nil {
		return nil, err
	}
	names := make([]string, 0, len(db.Tables))
	for n := range db.Tables {
		names = append(names, n)
	}
	return names, nil
}

func (e *Engine) GetTable(dbName, tableName string) (*Table, error) {
	e.mu.RLock()
	defer e.mu.RUnlock()
	db, err := e.getDB(dbName)
	if err != nil {
		return nil, err
	}
	t, exists := db.Tables[tableName]
	if !exists {
		return nil, fmt.Errorf("table %q does not exist", tableName)
	}
	return t, nil
}

// GetAllSchemas returns db -> table -> columns for the entire engine (for dynamic UI)
func (e *Engine) GetAllSchemas() map[string]map[string][]Column {
	e.mu.RLock()
	defer e.mu.RUnlock()
	result := make(map[string]map[string][]Column)
	for dbName, db := range e.databases {
		result[dbName] = make(map[string][]Column)
		for tblName, tbl := range db.Tables {
			cols := make([]Column, len(tbl.Columns))
			copy(cols, tbl.Columns)
			result[dbName][tblName] = cols
		}
	}
	return result
}

// InsertWithID inserts a record with a pre-assigned ID (for replication — prevents duplication)
func (e *Engine) InsertWithID(dbName, tableName, id string, data map[string]interface{}) error {
	e.mu.Lock()
	defer e.mu.Unlock()
	db, err := e.getDB(dbName)
	if err != nil {
		return err
	}
	t, exists := db.Tables[tableName]
	if !exists {
		return fmt.Errorf("table %q does not exist", tableName)
	}
	for k := range data {
		if !e.columnExists(t, k) {
			return fmt.Errorf("column %q does not exist in table %q", k, tableName)
		}
	}
	// Idempotent: skip if already exists
	for _, rec := range t.Records {
		if rec.ID == id {
			return nil
		}
	}
	t.Records = append(t.Records, Record{ID: id, Data: data, CreatedAt: time.Now(), UpdatedAt: time.Now()})
	return e.persistDB(dbName)
}

// Insert generates an ID and calls InsertWithID
func (e *Engine) Insert(dbName, tableName string, data map[string]interface{}) (string, error) {
	id := generateID()
	return id, e.InsertWithID(dbName, tableName, id, data)
}

func (e *Engine) SelectAll(dbName, tableName string) ([]Record, error) {
	e.mu.RLock()
	defer e.mu.RUnlock()
	db, err := e.getDB(dbName)
	if err != nil {
		return nil, err
	}
	t, exists := db.Tables[tableName]
	if !exists {
		return nil, fmt.Errorf("table %q does not exist", tableName)
	}
	records := make([]Record, len(t.Records))
	copy(records, t.Records)
	return records, nil
}

func (e *Engine) Search(dbName, tableName, column, value string) ([]Record, error) {
	e.mu.RLock()
	defer e.mu.RUnlock()
	db, err := e.getDB(dbName)
	if err != nil {
		return nil, err
	}
	t, exists := db.Tables[tableName]
	if !exists {
		return nil, fmt.Errorf("table %q does not exist", tableName)
	}
	var results []Record
	for _, rec := range t.Records {
		if v, ok := rec.Data[column]; ok {
			if fmt.Sprintf("%v", v) == value {
				results = append(results, rec)
			}
		}
	}
	return results, nil
}

func (e *Engine) Update(dbName, tableName, id string, updates map[string]interface{}) error {
	e.mu.Lock()
	defer e.mu.Unlock()
	db, err := e.getDB(dbName)
	if err != nil {
		return err
	}
	t, exists := db.Tables[tableName]
	if !exists {
		return fmt.Errorf("table %q does not exist", tableName)
	}
	for i, rec := range t.Records {
		if rec.ID == id {
			for k, v := range updates {
				t.Records[i].Data[k] = v
			}
			t.Records[i].UpdatedAt = time.Now()
			return e.persistDB(dbName)
		}
	}
	return fmt.Errorf("record with id %q not found", id)
}

func (e *Engine) DeleteRecord(dbName, tableName, id string) error {
	e.mu.Lock()
	defer e.mu.Unlock()
	db, err := e.getDB(dbName)
	if err != nil {
		return err
	}
	t, exists := db.Tables[tableName]
	if !exists {
		return fmt.Errorf("table %q does not exist", tableName)
	}
	for i, rec := range t.Records {
		if rec.ID == id {
			t.Records = append(t.Records[:i], t.Records[i+1:]...)
			return e.persistDB(dbName)
		}
	}
	return fmt.Errorf("record with id %q not found", id)
}

func (e *Engine) CountRecords(dbName, tableName string) (int, error) {
	e.mu.RLock()
	defer e.mu.RUnlock()
	db, err := e.getDB(dbName)
	if err != nil {
		return 0, err
	}
	t, exists := db.Tables[tableName]
	if !exists {
		return 0, fmt.Errorf("table %q does not exist", tableName)
	}
	return len(t.Records), nil
}

// ApplySnapshot replaces the entire state of a database (slaves use this)
func (e *Engine) ApplySnapshot(db *Database) error {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.databases[db.Name] = db
	return e.persistDB(db.Name)
}

// GetSnapshot returns a deep copy of a database
func (e *Engine) GetSnapshot(dbName string) (*Database, error) {
	e.mu.RLock()
	defer e.mu.RUnlock()
	db, err := e.getDB(dbName)
	if err != nil {
		return nil, err
	}
	data, err := json.Marshal(db)
	if err != nil {
		return nil, err
	}
	var copy Database
	if err := json.Unmarshal(data, &copy); err != nil {
		return nil, err
	}
	return &copy, nil
}

// GetSnapshotForShard returns a snapshot with only the records assigned to nodeID.
// shardFn(tableName, record) returns the nodeID that should own the record.
// If shardFn is nil, returns the full snapshot.
func (e *Engine) GetSnapshotForShard(dbName, nodeID string, shardFn func(tableName string, rec Record) string) (*Database, error) {
	e.mu.RLock()
	defer e.mu.RUnlock()

	db, err := e.getDB(dbName)
	if err != nil {
		return nil, err
	}

	data, err := json.Marshal(db)
	if err != nil {
		return nil, err
	}
	var copy Database
	if err := json.Unmarshal(data, &copy); err != nil {
		return nil, err
	}

	if shardFn == nil {
		return &copy, nil
	}

	for tblName, tbl := range copy.Tables {
		var shardedRecords []Record
		for _, rec := range tbl.Records {
			if shardFn(tblName, rec) == nodeID {
				shardedRecords = append(shardedRecords, rec)
			}
		}
		if shardedRecords == nil {
			shardedRecords = []Record{}
		}
		tbl.Records = shardedRecords
		copy.Tables[tblName] = tbl
	}
	return &copy, nil
}

func (e *Engine) getDB(name string) (*Database, error) {
	db, exists := e.databases[name]
	if !exists {
		return nil, fmt.Errorf("database %q does not exist", name)
	}
	return db, nil
}

func (e *Engine) columnExists(t *Table, colName string) bool {
	for _, c := range t.Columns {
		if c.Name == colName {
			return true
		}
	}
	return false
}

func (e *Engine) persistDB(name string) error {
	db, exists := e.databases[name]
	if !exists {
		return nil
	}
	path := filepath.Join(e.dataDir, name+".json")
	data, err := json.MarshalIndent(db, "", "  ")
	if err != nil {
		return fmt.Errorf("marshal error: %w", err)
	}
	return os.WriteFile(path, data, 0644)
}

func (e *Engine) loadFromDisk() error {
	entries, err := os.ReadDir(e.dataDir)
	if err != nil {
		if os.IsNotExist(err) {
			return nil
		}
		return err
	}
	for _, entry := range entries {
		if filepath.Ext(entry.Name()) != ".json" {
			continue
		}
		path := filepath.Join(e.dataDir, entry.Name())
		data, err := os.ReadFile(path)
		if err != nil {
			continue
		}
		var db Database
		if err := json.Unmarshal(data, &db); err != nil {
			continue
		}
		if db.Tables == nil {
			db.Tables = make(map[string]*Table)
		}
		e.databases[db.Name] = &db
	}
	return nil
}

func generateID() string {
	return fmt.Sprintf("%d", time.Now().UnixNano())
}
