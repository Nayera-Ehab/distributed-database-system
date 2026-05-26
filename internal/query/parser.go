// Package query provides a full dynamic SQL engine.
// Supports: SELECT (WHERE, AND/OR, LIKE, >, <, >=, <=, !=, ORDER BY, LIMIT, OFFSET)
//           INSERT, UPDATE, DELETE, CREATE/DROP DATABASE/TABLE, SHOW, COUNT/SUM/AVG/MIN/MAX
package query

import (
	"fmt"
	"math"
	"sort"
	"strconv"
	"strings"

	"distributed-db/internal/storage"
)

type QueryType string

const (
	QCreateDB    QueryType = "CREATE_DB"
	QDropDB      QueryType = "DROP_DB"
	QCreateTable QueryType = "CREATE_TABLE"
	QDropTable   QueryType = "DROP_TABLE"
	QInsert      QueryType = "INSERT"
	QSelect      QueryType = "SELECT"
	QUpdate      QueryType = "UPDATE"
	QDelete      QueryType = "DELETE"
	QShowDBs     QueryType = "SHOW_DATABASES"
	QShowTables  QueryType = "SHOW_TABLES"
)

// Condition represents a single WHERE condition
type Condition struct {
	Column   string
	Operator string // =, !=, >, <, >=, <=, LIKE, NOT LIKE
	Value    string
	Logic    string // AND, OR (how this joins with the NEXT condition)
}

type ParsedQuery struct {
	Type       QueryType
	Database   string
	Table      string
	Columns    []storage.Column
	SelectCols []string               // for SELECT col1, col2
	Data       map[string]interface{} // for INSERT, UPDATE
	Conditions []Condition            // multi-condition WHERE
	Condition  map[string]string      // kept for backward compat (single WHERE)
	RecordID   string
	OrderBy    string
	OrderDesc  bool
	Limit      int
	Offset     int
	IsAggregate bool
	AggregateFn string // COUNT, SUM, AVG, MIN, MAX
	AggregateCol string
	Page     int
	PageSize int
}

type QueryResult struct {
	Success     bool                   `json:"success"`
	Message     string                 `json:"message"`
	Records     []storage.Record       `json:"records,omitempty"`
	Columns     []storage.Column       `json:"columns,omitempty"`
	Tables      []string               `json:"tables,omitempty"`
	DBs         []string               `json:"databases,omitempty"`
	Meta        map[string]interface{} `json:"meta,omitempty"`
	AggResult   *AggregateResult       `json:"aggregate,omitempty"`
	TotalCount  int                    `json:"total_count,omitempty"`
	// Pagination metadata (used by UI)
	Total       int                    `json:"total,omitempty"`
	Page        int                    `json:"page,omitempty"`
	Pages       int                    `json:"pages,omitempty"`
	PageSize    int                    `json:"page_size,omitempty"`
}

type AggregateResult struct {
	Function string      `json:"function"`
	Column   string      `json:"column"`
	Value    interface{} `json:"value"`
}

// ── Parser ────────────────────────────────────────────────────────────────────

func Parse(raw string) (*ParsedQuery, error) {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return nil, fmt.Errorf("empty query")
	}
	upper := strings.ToUpper(raw)

	switch {
	case strings.HasPrefix(upper, "CREATE DATABASE"):
		return parseCreateDB(raw)
	case strings.HasPrefix(upper, "DROP DATABASE"):
		return parseDropDB(raw)
	case strings.HasPrefix(upper, "CREATE TABLE"):
		return parseCreateTable(raw)
	case strings.HasPrefix(upper, "DROP TABLE"):
		return parseDropTable(raw)
	case strings.HasPrefix(upper, "INSERT INTO"):
		return parseInsert(raw)
	case strings.HasPrefix(upper, "SELECT"):
		return parseSelect(raw)
	case strings.HasPrefix(upper, "UPDATE"):
		return parseUpdate(raw)
	case strings.HasPrefix(upper, "DELETE FROM"):
		return parseDelete(raw)
	case strings.HasPrefix(upper, "SHOW DATABASES"):
		return &ParsedQuery{Type: QShowDBs}, nil
	case strings.HasPrefix(upper, "SHOW TABLES"):
		return parseShowTables(raw)
	default:
		return nil, fmt.Errorf("unknown query type: %q", raw)
	}
}

func parseCreateDB(raw string) (*ParsedQuery, error) {
	parts := strings.Fields(raw)
	if len(parts) < 3 {
		return nil, fmt.Errorf("syntax: CREATE DATABASE <name>")
	}
	return &ParsedQuery{Type: QCreateDB, Database: parts[2]}, nil
}

func parseDropDB(raw string) (*ParsedQuery, error) {
	parts := strings.Fields(raw)
	if len(parts) < 3 {
		return nil, fmt.Errorf("syntax: DROP DATABASE <name>")
	}
	return &ParsedQuery{Type: QDropDB, Database: parts[2]}, nil
}

func parseCreateTable(raw string) (*ParsedQuery, error) {
	after := trimCasePrefix(raw, "CREATE TABLE ")
	parenStart := strings.Index(after, "(")
	parenEnd := strings.LastIndex(after, ")")
	if parenStart == -1 || parenEnd == -1 {
		return nil, fmt.Errorf("syntax: CREATE TABLE db.table (col:type, ...)")
	}
	tableRef := strings.TrimSpace(after[:parenStart])
	colDefs := after[parenStart+1 : parenEnd]
	db, table, err := splitTableRef(tableRef)
	if err != nil {
		return nil, err
	}
	cols, err := parseColumnDefs(colDefs)
	if err != nil {
		return nil, err
	}
	return &ParsedQuery{Type: QCreateTable, Database: db, Table: table, Columns: cols}, nil
}

func parseDropTable(raw string) (*ParsedQuery, error) {
	parts := strings.Fields(raw)
	if len(parts) < 3 {
		return nil, fmt.Errorf("syntax: DROP TABLE db.table")
	}
	db, table, err := splitTableRef(parts[2])
	if err != nil {
		return nil, err
	}
	return &ParsedQuery{Type: QDropTable, Database: db, Table: table}, nil
}

func parseInsert(raw string) (*ParsedQuery, error) {
	after := trimCasePrefix(raw, "INSERT INTO ")
	parenStart := strings.Index(after, "(")
	parenEnd := strings.LastIndex(after, ")")
	if parenStart == -1 || parenEnd == -1 {
		return nil, fmt.Errorf("syntax: INSERT INTO db.table (col=val, ...)")
	}
	tableRef := strings.TrimSpace(after[:parenStart])
	pairStr := after[parenStart+1 : parenEnd]
	db, table, err := splitTableRef(tableRef)
	if err != nil {
		return nil, err
	}
	data, err := parseKVPairs(pairStr)
	if err != nil {
		return nil, err
	}
	return &ParsedQuery{Type: QInsert, Database: db, Table: table, Data: data}, nil
}

// parseSelect handles full SELECT including aggregate functions, column lists, WHERE, ORDER BY, LIMIT, OFFSET
func parseSelect(raw string) (*ParsedQuery, error) {
	upper := strings.ToUpper(raw)

	// Check for aggregate: SELECT COUNT(*), SUM(col), AVG(col), MIN(col), MAX(col) FROM ...
	aggFns := []string{"COUNT(", "SUM(", "AVG(", "MIN(", "MAX("}
	isAgg := false
	aggFn := ""
	aggCol := ""
	for _, fn := range aggFns {
		if strings.Contains(upper, fn) {
			isAgg = true
			aggFn = strings.TrimSuffix(fn, "(")
			// Extract column from fn(col)
			start := strings.Index(upper, fn) + len(fn)
			end := strings.Index(upper[start:], ")")
			if end >= 0 {
				aggCol = strings.TrimSpace(raw[start : start+end])
				if aggCol == "*" {
					aggCol = "*"
				}
			}
			break
		}
	}

	fromIdx := strings.Index(upper, " FROM ")
	if fromIdx == -1 {
		return nil, fmt.Errorf("syntax: SELECT ... FROM db.table [WHERE ...] [ORDER BY ...] [LIMIT n]")
	}

	// Parse SELECT columns (between SELECT and FROM)
	colsPart := strings.TrimSpace(raw[6:fromIdx])
	var selectCols []string
	if !isAgg {
		if colsPart != "*" {
			for _, c := range strings.Split(colsPart, ",") {
				c = strings.TrimSpace(c)
				if c != "" {
					selectCols = append(selectCols, c)
				}
			}
		}
	}

	afterFrom := strings.TrimSpace(raw[fromIdx+6:])
	upperAfter := strings.ToUpper(afterFrom)

	// Find ORDER BY, LIMIT, OFFSET positions
	orderIdx := findKeyword(upperAfter, " ORDER BY ")
	limitIdx := findKeyword(upperAfter, " LIMIT ")
	offsetIdx := findKeyword(upperAfter, " OFFSET ")
	whereIdx := findKeyword(upperAfter, " WHERE ")

	// Extract table ref (everything up to first keyword)
	endOfTable := len(afterFrom)
	for _, idx := range []int{whereIdx, orderIdx, limitIdx, offsetIdx} {
		if idx >= 0 && idx < endOfTable {
			endOfTable = idx
		}
	}
	tableRef := strings.TrimSpace(afterFrom[:endOfTable])
	db, table, err := splitTableRef(tableRef)
	if err != nil {
		return nil, err
	}

	q := &ParsedQuery{
		Type:        QSelect,
		Database:    db,
		Table:       table,
		SelectCols:  selectCols,
		Condition:   map[string]string{},
		IsAggregate: isAgg,
		AggregateFn: aggFn,
		AggregateCol: aggCol,
	}

	// Parse WHERE conditions
	if whereIdx >= 0 {
		whereEnd := len(afterFrom)
		for _, idx := range []int{orderIdx, limitIdx, offsetIdx} {
			if idx >= 0 && idx < whereEnd && idx > whereIdx {
				whereEnd = idx
			}
		}
		whereClause := strings.TrimSpace(afterFrom[whereIdx+7 : whereEnd])
		conditions, err := parseWhereConditions(whereClause)
		if err != nil {
			return nil, err
		}
		q.Conditions = conditions
		// Also populate old Condition map for backward compat (first simple condition)
		if len(conditions) == 1 && conditions[0].Operator == "=" {
			q.Condition[conditions[0].Column] = conditions[0].Value
		}
	}

	// Parse ORDER BY
	if orderIdx >= 0 {
		orderEnd := len(afterFrom)
		for _, idx := range []int{limitIdx, offsetIdx} {
			if idx >= 0 && idx > orderIdx && idx < orderEnd {
				orderEnd = idx
			}
		}
		orderClause := strings.TrimSpace(afterFrom[orderIdx+9 : orderEnd])
		parts := strings.Fields(orderClause)
		if len(parts) > 0 {
			q.OrderBy = parts[0]
			if len(parts) > 1 && strings.ToUpper(parts[1]) == "DESC" {
				q.OrderDesc = true
			}
		}
	}

	// Parse LIMIT
	if limitIdx >= 0 {
		limitEnd := len(afterFrom)
		if offsetIdx >= 0 && offsetIdx > limitIdx {
			limitEnd = offsetIdx
		}
		limitStr := strings.TrimSpace(afterFrom[limitIdx+7 : limitEnd])
		q.Limit, _ = strconv.Atoi(strings.Fields(limitStr)[0])
	}

	// Parse OFFSET
	if offsetIdx >= 0 {
		offsetStr := strings.TrimSpace(afterFrom[offsetIdx+8:])
		if parts := strings.Fields(offsetStr); len(parts) > 0 {
			q.Offset, _ = strconv.Atoi(parts[0])
		}
	}

	return q, nil
}

func parseUpdate(raw string) (*ParsedQuery, error) {
	upper := strings.ToUpper(raw)
	setIdx := strings.Index(upper, " SET ")
	whereIdx := strings.Index(upper, " WHERE ")
	if setIdx == -1 || whereIdx == -1 {
		return nil, fmt.Errorf("syntax: UPDATE db.table SET col=val WHERE id = recordID")
	}
	tableRef := strings.TrimSpace(raw[7:setIdx])
	setPart := strings.TrimSpace(raw[setIdx+5 : whereIdx])
	wherePart := strings.TrimSpace(raw[whereIdx+7:])
	db, table, err := splitTableRef(tableRef)
	if err != nil {
		return nil, err
	}
	updates, err := parseKVPairs(setPart)
	if err != nil {
		return nil, err
	}
	wParts := strings.SplitN(wherePart, "=", 2)
	if len(wParts) != 2 || strings.TrimSpace(strings.ToUpper(wParts[0])) != "ID" {
		return nil, fmt.Errorf("UPDATE WHERE clause must use 'id = recordID'")
	}
	return &ParsedQuery{
		Type: QUpdate, Database: db, Table: table, Data: updates,
		RecordID: strings.TrimSpace(wParts[1]),
	}, nil
}

func parseDelete(raw string) (*ParsedQuery, error) {
	afterFrom := trimCasePrefix(raw, "DELETE FROM ")
	upper := strings.ToUpper(afterFrom)
	whereIdx := findKeyword(upper, " WHERE ")
	if whereIdx == -1 {
		return nil, fmt.Errorf("syntax: DELETE FROM db.table WHERE id = recordID")
	}
	tableRef := strings.TrimSpace(afterFrom[:whereIdx])
	wherePart := strings.TrimSpace(afterFrom[whereIdx+7:])
	db, table, err := splitTableRef(tableRef)
	if err != nil {
		return nil, err
	}
	wParts := strings.SplitN(wherePart, "=", 2)
	if len(wParts) != 2 || strings.TrimSpace(strings.ToUpper(wParts[0])) != "ID" {
		return nil, fmt.Errorf("DELETE WHERE clause must use 'id = recordID'")
	}
	return &ParsedQuery{
		Type: QDelete, Database: db, Table: table,
		RecordID: strings.TrimSpace(wParts[1]),
	}, nil
}

func parseShowTables(raw string) (*ParsedQuery, error) {
	upper := strings.ToUpper(raw)
	fromIdx := strings.Index(upper, " FROM ")
	if fromIdx == -1 {
		return nil, fmt.Errorf("syntax: SHOW TABLES FROM <database>")
	}
	db := strings.TrimSpace(raw[fromIdx+6:])
	return &ParsedQuery{Type: QShowTables, Database: db}, nil
}

// parseWhereConditions parses: col = val AND col2 > val2 OR col3 LIKE '%val%'
func parseWhereConditions(where string) ([]Condition, error) {
	var conditions []Condition
	// Split on AND/OR (case-insensitive), keeping track of logic operators
	tokens := splitOnLogicOps(where)
	for i, tok := range tokens {
		cond, logic, err := parseSingleCondition(tok.expr)
		if err != nil {
			return nil, err
		}
		_ = logic
		if i < len(tokens)-1 {
			cond.Logic = tokens[i].nextLogic
		}
		conditions = append(conditions, cond)
	}
	return conditions, nil
}

type logicToken struct {
	expr      string
	nextLogic string
}

// splitOnLogicOps splits "a=1 AND b=2 OR c=3" into [{expr:"a=1",next:"AND"},{expr:"b=2",next:"OR"},{expr:"c=3",next:""}]
func splitOnLogicOps(s string) []logicToken {
	var tokens []logicToken
	upper := strings.ToUpper(s)
	i := 0
	for i < len(s) {
		andIdx := findKeyword(upper[i:], " AND ")
		orIdx := findKeyword(upper[i:], " OR ")
		if andIdx == -1 && orIdx == -1 {
			tokens = append(tokens, logicToken{expr: strings.TrimSpace(s[i:])})
			break
		}
		var splitAt int
		var logic string
		if andIdx == -1 {
			splitAt = orIdx
			logic = "OR"
		} else if orIdx == -1 {
			splitAt = andIdx
			logic = "AND"
		} else if andIdx < orIdx {
			splitAt = andIdx
			logic = "AND"
		} else {
			splitAt = orIdx
			logic = "OR"
		}
		tokens = append(tokens, logicToken{expr: strings.TrimSpace(s[i : i+splitAt]), nextLogic: logic})
		skip := 5
		if logic == "OR" {
			skip = 4
		}
		i = i + splitAt + skip
	}
	return tokens
}

func parseSingleCondition(expr string) (Condition, string, error) {
	expr = strings.TrimSpace(expr)
	upper := strings.ToUpper(expr)

	// Check for NOT LIKE
	if idx := strings.Index(upper, " NOT LIKE "); idx >= 0 {
		col := strings.TrimSpace(expr[:idx])
		val := strings.TrimSpace(expr[idx+10:])
		val = stripQuotes(val)
		return Condition{Column: col, Operator: "NOT LIKE", Value: val}, "", nil
	}
	// Check for LIKE
	if idx := strings.Index(upper, " LIKE "); idx >= 0 {
		col := strings.TrimSpace(expr[:idx])
		val := strings.TrimSpace(expr[idx+6:])
		val = stripQuotes(val)
		return Condition{Column: col, Operator: "LIKE", Value: val}, "", nil
	}
	// Check for >= <= != first (before > < =)
	ops := []string{">=", "<=", "!=", ">", "<", "="}
	for _, op := range ops {
		if idx := strings.Index(expr, op); idx >= 0 {
			col := strings.TrimSpace(expr[:idx])
			val := strings.TrimSpace(expr[idx+len(op):])
			val = stripQuotes(val)
			return Condition{Column: col, Operator: op, Value: val}, "", nil
		}
	}
	return Condition{}, "", fmt.Errorf("invalid condition: %q", expr)
}

// ── Executor ──────────────────────────────────────────────────────────────────

type Executor struct {
	engine   *storage.Engine
	isMaster bool
}

func NewExecutor(engine *storage.Engine, isMaster bool) *Executor {
	return &Executor{engine: engine, isMaster: isMaster}
}

func (ex *Executor) Execute(q *ParsedQuery) *QueryResult {
	switch q.Type {

	case QCreateDB:
		if !ex.isMaster {
			return fail("only master can create databases")
		}
		if err := ex.engine.CreateDatabase(q.Database); err != nil {
			return fail(err.Error())
		}
		return ok(fmt.Sprintf("Database %q created", q.Database))

	case QDropDB:
		if !ex.isMaster {
			return fail("only master can drop databases")
		}
		if err := ex.engine.DropDatabase(q.Database); err != nil {
			return fail(err.Error())
		}
		return ok(fmt.Sprintf("Database %q dropped", q.Database))

	case QCreateTable:
		if !ex.isMaster {
			return fail("only master can create tables")
		}
		if err := ex.engine.CreateTable(q.Database, q.Table, q.Columns); err != nil {
			return fail(err.Error())
		}
		return ok(fmt.Sprintf("Table %q created in %q", q.Table, q.Database))

	case QDropTable:
		if err := ex.engine.DropTable(q.Database, q.Table); err != nil {
			return fail(err.Error())
		}
		return ok(fmt.Sprintf("Table %q dropped", q.Table))

	case QInsert:
		id, err := ex.engine.Insert(q.Database, q.Table, q.Data)
		if err != nil {
			return fail(err.Error())
		}
		return &QueryResult{Success: true,
			Message: fmt.Sprintf("Record inserted (id=%s)", id),
			Meta:    map[string]interface{}{"id": id}}

	case QSelect:
		return ex.executeSelect(q)

	case QUpdate:
		if err := ex.engine.Update(q.Database, q.Table, q.RecordID, q.Data); err != nil {
			return fail(err.Error())
		}
		return ok("Record updated")

	case QDelete:
		if err := ex.engine.DeleteRecord(q.Database, q.Table, q.RecordID); err != nil {
			return fail(err.Error())
		}
		return ok("Record deleted")

	case QShowDBs:
		dbs := ex.engine.ListDatabases()
		return &QueryResult{Success: true, DBs: dbs, Message: fmt.Sprintf("%d database(s)", len(dbs))}

	case QShowTables:
		tables, err := ex.engine.ListTables(q.Database)
		if err != nil {
			return fail(err.Error())
		}
		return &QueryResult{Success: true, Tables: tables, Message: fmt.Sprintf("%d table(s)", len(tables))}

	default:
		return fail("unsupported query type")
	}
}

func (ex *Executor) executeSelect(q *ParsedQuery) *QueryResult {
	// Fetch all records
	allRecords, err := ex.engine.SelectAll(q.Database, q.Table)
	if err != nil {
		return fail(err.Error())
	}

	// WHERE filter
	var filtered []storage.Record
	if len(q.Conditions) > 0 {
		filtered = applyConditions(allRecords, q.Conditions)
	} else {
		filtered = allRecords
	}
	totalCount := len(filtered)

	// Aggregates (always over full filtered set, ignoring LIMIT/page)
	if q.IsAggregate {
		result := computeAggregate(filtered, q.AggregateFn, q.AggregateCol)
		return &QueryResult{
			Success:    true,
			Message:    fmt.Sprintf("%s(%s) = %v", q.AggregateFn, q.AggregateCol, result.Value),
			AggResult:  result,
			TotalCount: totalCount,
			Total:      totalCount,
		}
	}

	// ORDER BY
	if q.OrderBy != "" {
		sortRecords(filtered, q.OrderBy, q.OrderDesc)
	}

	// Decide page + pageSize
	pageSize := q.PageSize
	pageNum  := q.Page
	if pageSize <= 0 { pageSize = 50 }   // default 50
	if pageNum  <= 0 { pageNum  = 1  }

	// If LIMIT is set and no explicit page, honour LIMIT/OFFSET directly
	if q.Limit > 0 && q.Page <= 0 {
		start := q.Offset
		if start > totalCount { start = totalCount }
		end := start + q.Limit
		if end > totalCount { end = totalCount }
		paged := filtered[start:end]
		if len(q.SelectCols) > 0 { paged = projectColumns(paged, q.SelectCols) }
		t, _ := ex.engine.GetTable(q.Database, q.Table)
		res := &QueryResult{
			Success:    true,
			Records:    paged,
			Message:    fmt.Sprintf("%d record(s) (total: %d)", len(paged), totalCount),
			TotalCount: totalCount,
			Total:      totalCount,
			Page:       1,
			Pages:      1,
			PageSize:   len(paged),
		}
		if t != nil { res.Columns = t.Columns }
		return res
	}

	// Server-side pagination
	totalPages := (totalCount + pageSize - 1) / pageSize
	if totalPages == 0 { totalPages = 1 }
	if pageNum > totalPages { pageNum = totalPages }

	start := (pageNum - 1) * pageSize
	if start > totalCount { start = totalCount }
	end := start + pageSize
	if end > totalCount { end = totalCount }

	paged := filtered[start:end]
	if len(q.SelectCols) > 0 {
		paged = projectColumns(paged, q.SelectCols)
	}

	t, _ := ex.engine.GetTable(q.Database, q.Table)
	res := &QueryResult{
		Success:    true,
		Records:    paged,
		Message:    fmt.Sprintf("%d record(s) — page %d/%d (total: %d)", len(paged), pageNum, totalPages, totalCount),
		TotalCount: totalCount,
		Total:      totalCount,
		Page:       pageNum,
		Pages:      totalPages,
		PageSize:   pageSize,
	}
	if t != nil {
		res.Columns = t.Columns
	}
	return res
}

// applyConditions filters records by AND/OR condition chain
func applyConditions(records []storage.Record, conditions []Condition) []storage.Record {
	if len(conditions) == 0 {
		return records
	}
	var result []storage.Record
	for _, rec := range records {
		if evaluateConditions(rec, conditions) {
			result = append(result, rec)
		}
	}
	return result
}

func evaluateConditions(rec storage.Record, conditions []Condition) bool {
	if len(conditions) == 0 {
		return true
	}
	result := matchCondition(rec, conditions[0])
	for i := 1; i < len(conditions); i++ {
		logic := conditions[i-1].Logic
		next := matchCondition(rec, conditions[i])
		if strings.ToUpper(logic) == "OR" {
			result = result || next
		} else {
			result = result && next
		}
	}
	return result
}

func matchCondition(rec storage.Record, cond Condition) bool {
	val, ok := rec.Data[cond.Column]
	if !ok {
		// Also check by id
		if strings.ToUpper(cond.Column) == "ID" {
			val = rec.ID
		} else {
			return false
		}
	}
	valStr := fmt.Sprintf("%v", val)
	condVal := cond.Value

	switch cond.Operator {
	case "=":
		return strings.EqualFold(valStr, condVal)
	case "!=":
		return !strings.EqualFold(valStr, condVal)
	case "LIKE":
		return likeMatch(valStr, condVal)
	case "NOT LIKE":
		return !likeMatch(valStr, condVal)
	case ">", "<", ">=", "<=":
		return compareNumeric(valStr, condVal, cond.Operator)
	}
	return false
}

// likeMatch handles SQL LIKE patterns: % = any chars, _ = single char
func likeMatch(s, pattern string) bool {
	s = strings.ToLower(s)
	pattern = strings.ToLower(pattern)
	// Convert SQL LIKE to simple matching
	if !strings.Contains(pattern, "%") && !strings.Contains(pattern, "_") {
		return s == pattern
	}
	return sqlLikeMatch(s, pattern)
}

func sqlLikeMatch(s, p string) bool {
	if p == "%" {
		return true
	}
	if p == "" {
		return s == ""
	}
	if p[0] == '%' {
		for i := 0; i <= len(s); i++ {
			if sqlLikeMatch(s[i:], p[1:]) {
				return true
			}
		}
		return false
	}
	if len(s) == 0 {
		return false
	}
	if p[0] == '_' || p[0] == s[0] {
		return sqlLikeMatch(s[1:], p[1:])
	}
	return false
}

func compareNumeric(a, b, op string) bool {
	af, errA := strconv.ParseFloat(a, 64)
	bf, errB := strconv.ParseFloat(b, 64)
	if errA != nil || errB != nil {
		// String comparison fallback
		switch op {
		case ">":
			return a > b
		case "<":
			return a < b
		case ">=":
			return a >= b
		case "<=":
			return a <= b
		}
		return false
	}
	switch op {
	case ">":
		return af > bf
	case "<":
		return af < bf
	case ">=":
		return af >= bf
	case "<=":
		return af <= bf
	}
	return false
}

func sortRecords(records []storage.Record, col string, desc bool) {
	sort.SliceStable(records, func(i, j int) bool {
		vi := fmt.Sprintf("%v", records[i].Data[col])
		vj := fmt.Sprintf("%v", records[j].Data[col])
		fi, erri := strconv.ParseFloat(vi, 64)
		fj, errj := strconv.ParseFloat(vj, 64)
		var less bool
		if erri == nil && errj == nil {
			less = fi < fj
		} else {
			less = vi < vj
		}
		if desc {
			return !less
		}
		return less
	})
}

func projectColumns(records []storage.Record, cols []string) []storage.Record {
	result := make([]storage.Record, len(records))
	for i, rec := range records {
		newData := make(map[string]interface{})
		for _, c := range cols {
			if v, ok := rec.Data[c]; ok {
				newData[c] = v
			}
		}
		result[i] = storage.Record{ID: rec.ID, Data: newData, CreatedAt: rec.CreatedAt, UpdatedAt: rec.UpdatedAt}
	}
	return result
}

func computeAggregate(records []storage.Record, fn, col string) *AggregateResult {
	switch strings.ToUpper(fn) {
	case "COUNT":
		return &AggregateResult{Function: "COUNT", Column: col, Value: len(records)}
	case "SUM":
		sum := 0.0
		for _, rec := range records {
			if v, ok := rec.Data[col]; ok {
				f, err := strconv.ParseFloat(fmt.Sprintf("%v", v), 64)
				if err == nil {
					sum += f
				}
			}
		}
		return &AggregateResult{Function: "SUM", Column: col, Value: sum}
	case "AVG":
		if len(records) == 0 {
			return &AggregateResult{Function: "AVG", Column: col, Value: 0}
		}
		sum := 0.0
		count := 0
		for _, rec := range records {
			if v, ok := rec.Data[col]; ok {
				f, err := strconv.ParseFloat(fmt.Sprintf("%v", v), 64)
				if err == nil {
					sum += f
					count++
				}
			}
		}
		if count == 0 {
			return &AggregateResult{Function: "AVG", Column: col, Value: 0}
		}
		return &AggregateResult{Function: "AVG", Column: col, Value: sum / float64(count)}
	case "MIN":
		minVal := math.MaxFloat64
		found := false
		for _, rec := range records {
			if v, ok := rec.Data[col]; ok {
				f, err := strconv.ParseFloat(fmt.Sprintf("%v", v), 64)
				if err == nil && f < minVal {
					minVal = f
					found = true
				}
			}
		}
		if !found {
			return &AggregateResult{Function: "MIN", Column: col, Value: nil}
		}
		return &AggregateResult{Function: "MIN", Column: col, Value: minVal}
	case "MAX":
		maxVal := -math.MaxFloat64
		found := false
		for _, rec := range records {
			if v, ok := rec.Data[col]; ok {
				f, err := strconv.ParseFloat(fmt.Sprintf("%v", v), 64)
				if err == nil && f > maxVal {
					maxVal = f
					found = true
				}
			}
		}
		if !found {
			return &AggregateResult{Function: "MAX", Column: col, Value: nil}
		}
		return &AggregateResult{Function: "MAX", Column: col, Value: maxVal}
	}
	return &AggregateResult{Function: fn, Column: col, Value: nil}
}

// ── Helpers ───────────────────────────────────────────────────────────────────

func ok(msg string) *QueryResult  { return &QueryResult{Success: true, Message: msg} }
func fail(msg string) *QueryResult { return &QueryResult{Success: false, Message: msg} }

func splitTableRef(ref string) (string, string, error) {
	parts := strings.SplitN(ref, ".", 2)
	if len(parts) != 2 {
		return "", "", fmt.Errorf("expected db.table format, got %q", ref)
	}
	return strings.TrimSpace(parts[0]), strings.TrimSpace(parts[1]), nil
}

func parseColumnDefs(defs string) ([]storage.Column, error) {
	var cols []storage.Column
	for _, def := range strings.Split(defs, ",") {
		def = strings.TrimSpace(def)
		if def == "" {
			continue
		}
		parts := strings.SplitN(def, ":", 2)
		if len(parts) != 2 {
			return nil, fmt.Errorf("invalid column definition: %q (use name:type)", def)
		}
		name := strings.TrimSpace(parts[0])
		typ := strings.TrimSpace(strings.ToLower(parts[1]))
		modParts := strings.Split(typ, ":")
		baseType := modParts[0]
		col := storage.Column{Name: name, Type: storage.ColumnType(baseType)}
		for _, mod := range modParts[1:] {
			switch strings.ToLower(mod) {
			case "pk", "primarykey":
				col.PrimaryKey = true
			case "notnull", "not_null":
				col.NotNull = true
			case "unique":
				col.Unique = true
			}
		}
		cols = append(cols, col)
	}
	if len(cols) == 0 {
		return nil, fmt.Errorf("no columns defined")
	}
	return cols, nil
}

func parseKVPairs(pairs string) (map[string]interface{}, error) {
	result := make(map[string]interface{})
	tokens := smartSplitKV(pairs)
	for _, token := range tokens {
		token = strings.TrimSpace(token)
		if token == "" {
			continue
		}
		eqIdx := strings.Index(token, "=")
		if eqIdx == -1 {
			return nil, fmt.Errorf("invalid key=value pair: %q", token)
		}
		key := strings.TrimSpace(token[:eqIdx])
		val := strings.TrimSpace(token[eqIdx+1:])
		val = stripQuotes(val)
		result[key] = val
	}
	return result, nil
}

func stripQuotes(s string) string {
	if len(s) >= 2 && ((s[0] == '\'' && s[len(s)-1] == '\'') || (s[0] == '"' && s[len(s)-1] == '"')) {
		return s[1 : len(s)-1]
	}
	return s
}

func smartSplitKV(s string) []string {
	var tokens []string
	var current strings.Builder
	inQuote := false
	quoteChar := rune(0)
	for _, ch := range s {
		switch {
		case !inQuote && (ch == '\'' || ch == '"'):
			inQuote = true
			quoteChar = ch
			current.WriteRune(ch)
		case inQuote && ch == quoteChar:
			inQuote = false
			quoteChar = 0
			current.WriteRune(ch)
		case !inQuote && ch == ',':
			tokens = append(tokens, current.String())
			current.Reset()
		default:
			current.WriteRune(ch)
		}
	}
	if current.Len() > 0 {
		tokens = append(tokens, current.String())
	}
	return tokens
}

func trimCasePrefix(s, prefix string) string {
	if len(s) >= len(prefix) {
		return s[len(prefix):]
	}
	return s
}

// findKeyword finds a keyword in s (case-already-upper) and returns its index or -1
func findKeyword(upper, kw string) int {
	idx := strings.Index(upper, kw)
	return idx
}
