// Package nlp provides natural language → SQL translation.
// Three engines in priority order:
//   1. Claude API (Anthropic) — if API key set
//   2. Gemini API (Google)    — if Gemini key set, free tier
//   3. Rule-based engine      — always works, no key needed, Arabic + English
package nlp

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"regexp"
	"strconv"
	"strings"
	"time"
	"unicode"
)

// ─────────────────────────────────────────────────────────────────────────────
// Types
// ─────────────────────────────────────────────────────────────────────────────

type Translator struct {
	APIKey     string                            // Anthropic Claude key
	GeminiKey  string                            // Google Gemini key
	SchemaHint map[string]map[string][]string    // db → table → []colName
}

type Result struct {
	Input       string `json:"input"`
	Query       string `json:"query"`
	Confidence  string `json:"confidence"`  // "high" | "medium" | "low"
	Explanation string `json:"explanation"`
	Blocked     bool   `json:"blocked,omitempty"`
	Engine      string `json:"engine"` // "rule-based" | "gemini" | "claude"
}

func New() *Translator                    { return &Translator{} }
func NewWithKey(k string) *Translator     { return &Translator{APIKey: k} }
func (t *Translator) SetAPIKey(k string)  { t.APIKey = k }
func (t *Translator) SetGeminiKey(k string) { t.GeminiKey = k }
func (t *Translator) SetSchema(s map[string]map[string][]string) { t.SchemaHint = s }

// Translate routes to the best available engine.
func (t *Translator) Translate(input string) *Result {
	if t.APIKey != "" {
		if r := t.translateClaude(input); r != nil {
			r.Engine = "claude"
			return r
		}
	}
	if t.GeminiKey != "" {
		if r := t.translateGemini(input); r != nil {
			r.Engine = "gemini"
			return r
		}
	}
	r := t.translateRuleBased(input)
	r.Engine = "rule-based"
	return r
}

// ─────────────────────────────────────────────────────────────────────────────
// Rule-Based Engine — improved intent detection + schema-aware column matching
// ─────────────────────────────────────────────────────────────────────────────

// arabicToEn maps Arabic keywords to English equivalents before processing.
var arabicToEn = map[string]string{
	// verbs / actions
	"هات": "select", "اعرض": "select", "أعرض": "select", "اجلب": "select",
	"أجلب": "select", "احضر": "select", "أحضر": "select", "ابحث": "select",
	"أبحث": "select", "عرض": "select", "اظهر": "select", "أظهر": "select",
	"جيب": "select", "قائمة": "select", "اسرد": "select",
	"أضف": "insert", "اضف": "insert", "سجل جديد": "insert", "ادخل": "insert",
	"أدخل": "insert", "ارسم": "insert",
	"احذف": "delete", "احذفه": "delete", "امسح": "delete", "ازيل": "delete",
	"أزيل": "delete", "حذف": "delete",
	"عدل": "update", "عدّل": "update", "غير": "update", "حدث": "update",
	"تعديل": "update", "تحديث": "update",
	"أنشئ": "create", "انشئ": "create", "اصنع": "create", "انشأ": "create",
	"احذف قاعدة": "drop database", "احذف جدول": "drop table",

	// nouns
	"كل": "all", "جميع": "all", "جميعهم": "all",
	"قواعد البيانات": "databases", "قاعدة البيانات": "databases",
	"الجداول": "tables", "الجدول": "tables",
	"العملاء": "clients", "الزبائن": "clients", "المستخدمين": "users",
	"الطلاب": "students", "الموظفين": "employees", "الطلبات": "orders",
	"المنتجات": "products", "الحسابات": "accounts",

	// fields
	"رصيد": "balance", "رصيده": "balance", "رصيدهم": "balance",
	"مدينة": "city", "المدينة": "city", "مدينته": "city",
	"اسم": "name", "الاسم": "name", "اسمه": "name",
	"عمر": "age", "العمر": "age", "سن": "age",
	"راتب": "salary", "الراتب": "salary",
	"تاريخ": "date", "التاريخ": "date",
	"نوع": "type", "النوع": "type", "جنس": "gender",

	// conditions
	"أكبر من": "greater than", "أكثر من": "greater than", "فوق": "above",
	"أصغر من": "less than", "أقل من": "less than", "تحت": "below",
	"يساوي": "=", "يعادل": "=", "مثل": "like",
	"يحتوي": "contains", "يحتوي على": "contains", "به": "contains",
	"من": "from", "في": "in", "حيث": "where",
	"اللي": "where", "الذين": "where", "التي": "where",

	// aggregates
	"عدد": "count", "كم عدد": "count", "كم": "count",
	"مجموع": "sum", "متوسط": "avg", "أعلى": "max", "أدنى": "min",

	// order
	"ترتيب تنازلي": "order desc", "ترتيب تصاعدي": "order asc",
	"ترتيب": "order by", "تنازلي": "desc", "تصاعدي": "asc",
	"أكبر": "max", "أصغر": "min", "أعلى قيمة": "max",

	// limit
	"أول": "top", "فقط": "limit", "آخر": "last",
}

func translateArabic(input string) string {
	// Longest match first — sort by length descending
	result := input
	// multi-word first
	for ar, en := range arabicToEn {
		if strings.Contains(ar, " ") {
			result = strings.ReplaceAll(result, ar, en)
		}
	}
	for ar, en := range arabicToEn {
		if !strings.Contains(ar, " ") {
			result = strings.ReplaceAll(result, ar, " "+en+" ")
		}
	}
	return result
}

func (t *Translator) translateRuleBased(rawInput string) *Result {
	original := rawInput
	rawInput  = strings.TrimSpace(rawInput)

	// ── Step 1: normalize ────────────────────────────────────────────────────
	normalized := translateArabic(rawInput)
	normalized  = strings.ToLower(normalized)
	normalized  = collapseSpaces(normalized)

	// ── Step 2: detect intent ────────────────────────────────────────────────
	intent := detectIntent(normalized)

	// ── Step 3: special one-shot commands ────────────────────────────────────
	if intent == "showdatabases" {
		return &Result{Input: original, Query: "SHOW DATABASES",
			Confidence: "high", Explanation: "List all databases"}
	}

	// Detect db and table from schema hint
	db, table, cols := t.detectTable(normalized, rawInput)

	if intent == "showtables" {
		if db != "" {
			return &Result{Input: original, Query: "SHOW TABLES FROM " + db,
				Confidence: "high", Explanation: "List tables in " + db}
		}
		return &Result{Input: original, Query: "SHOW DATABASES",
			Confidence: "medium", Explanation: "No database specified — showing databases"}
	}

	if intent == "create" && containsAny(normalized, []string{"database", "db"}) {
		name := extractNewName(normalized, []string{"database", "db", "create"})
		if name == "" { name = "newdb" }
		return &Result{Input: original, Query: "CREATE DATABASE " + name,
			Confidence: "high", Explanation: "Create database: " + name}
	}
	if intent == "create" && containsAny(normalized, []string{"table"}) {
		if db != "" && table != "" {
			colDefs := buildColDefs(normalized, cols)
			return &Result{Input: original,
				Query:       fmt.Sprintf("CREATE TABLE %s.%s (%s)", db, table, colDefs),
				Confidence:  "medium",
				Explanation: fmt.Sprintf("Create table %s.%s", db, table)}
		}
	}

	// ── Step 4: for SELECT/INSERT/UPDATE/DELETE we need a table ──────────────
	if db == "" || table == "" {
		// Try harder: look for known table keywords in raw input
		db, table, cols = t.detectTableFuzzy(rawInput)
	}

	if db == "" || table == "" {
		return &Result{Input: original, Query: "", Confidence: "low",
			Explanation: "Could not identify which table to query. " +
				"Try: 'show all from bank.client' or 'select * from bank.client'"}
	}

	dbTable := db + "." + table

	switch intent {
	case "count":
		where := buildWhere(normalized, cols)
		q := "SELECT COUNT(*) FROM " + dbTable
		if where != "" { q += " WHERE " + where }
		return &Result{Input: original, Query: q, Confidence: "high",
			Explanation: fmt.Sprintf("Count records in %s", dbTable)}

	case "aggregate":
		fn, col := detectAggregate(normalized, cols)
		q := fmt.Sprintf("SELECT %s(%s) FROM %s", fn, col, dbTable)
		return &Result{Input: original, Query: q, Confidence: "high",
			Explanation: fmt.Sprintf("%s of %s in %s", fn, col, dbTable)}

	case "insert":
		pairs := extractInsertPairs(normalized, cols)
		if len(pairs) == 0 {
			colParts := []string{}
			for _, c := range cols { colParts = append(colParts, c+"=") }
			pairs = colParts
		}
		q := fmt.Sprintf("INSERT INTO %s (%s)", dbTable, strings.Join(pairs, ", "))
		return &Result{Input: original, Query: q, Confidence: "medium",
			Explanation: "Insert new record into " + dbTable}

	case "delete":
		where := buildWhere(normalized, cols)
		if where == "" {
			// Safety: block bulk delete without WHERE
			return &Result{Input: original, Blocked: true,
				Explanation: "Bulk DELETE without WHERE is blocked for safety. Specify a condition."}
		}
		q := fmt.Sprintf("DELETE FROM %s WHERE %s", dbTable, where)
		return &Result{Input: original, Query: q, Confidence: "medium",
			Explanation: "Delete records from " + dbTable + " where " + where}

	case "update":
		where := buildWhereID(normalized)
		set   := buildSetClause(normalized, cols)
		if where == "" || set == "" {
			return &Result{Input: original, Query: "", Confidence: "low",
				Explanation: "Could not extract SET or WHERE for UPDATE. " +
					"Try: 'update bank.client set balance=5000 where id=abc'"}
		}
		q := fmt.Sprintf("UPDATE %s SET %s WHERE %s", dbTable, set, where)
		return &Result{Input: original, Query: q, Confidence: "medium",
			Explanation: "Update " + dbTable}

	default: // select
		where := buildWhere(normalized, cols)
		order := buildOrder(normalized, cols)
		limit := buildLimit(normalized)

		q := "SELECT * FROM " + dbTable
		if where != "" { q += " WHERE " + where }
		if order != "" { q += " ORDER BY " + order }
		if limit != "" { q += " LIMIT " + limit }

		conf := "high"
		if where == "" && order == "" { conf = "medium" }
		return &Result{Input: original, Query: q, Confidence: conf,
			Explanation: fmt.Sprintf("Select from %s%s%s%s",
				dbTable,
				cond(" WHERE ", where),
				cond(" ORDER BY ", order),
				cond(" LIMIT ", limit))}
	}
}

func cond(prefix, val string) string {
	if val == "" { return "" }
	return prefix + val
}

// ─────────────────────────────────────────────────────────────────────────────
// Intent detection
// ─────────────────────────────────────────────────────────────────────────────

func detectIntent(norm string) string {
	switch {
	case containsAny(norm, []string{"show database", "list database", "all database", "databases"}):
		return "showdatabases"
	case containsAny(norm, []string{"show table", "list table", "tables from", "all table"}):
		return "showtables"
	case containsAny(norm, []string{"count", "how many", "number of", "كم"}):
		return "count"
	case containsAny(norm, []string{" sum ", " avg ", " average ", " max ", " min ", "total of", "sum of", "average of"}):
		return "aggregate"
	case containsAny(norm, []string{"insert", "add ", "new record", "create record"}):
		return "insert"
	case containsAny(norm, []string{"delete", "remove ", "erase"}):
		return "delete"
	case containsAny(norm, []string{"update", "modify", "change ", "edit ", "set "}):
		return "update"
	case containsAny(norm, []string{"create ", "make "}):
		return "create"
	default:
		return "select"
	}
}

// ─────────────────────────────────────────────────────────────────────────────
// Table detection — schema-aware
// ─────────────────────────────────────────────────────────────────────────────

// detectTable tries to identify db.table from normalized input using schema.
func (t *Translator) detectTable(norm, raw string) (db, table string, cols []string) {
	if t.SchemaHint == nil {
		return t.detectTableFuzzy(raw)
	}

	rawLower := strings.ToLower(raw)
	normLower := strings.ToLower(norm)

	// Explicit "db.table" pattern in raw input
	dotRe := regexp.MustCompile(`(\w+)\.(\w+)`)
	if m := dotRe.FindStringSubmatch(rawLower); m != nil {
		for schDB, tables := range t.SchemaHint {
			if strings.EqualFold(schDB, m[1]) {
				for schTbl, schCols := range tables {
					if strings.EqualFold(schTbl, m[2]) {
						return schDB, schTbl, schCols
					}
				}
			}
		}
	}

	// Score each db.table by how many of its names appear in input
	type candidate struct{ db, tbl string; cols []string; score int }
	var best candidate

	for schDB, tables := range t.SchemaHint {
		dbScore := 0
		if strings.Contains(normLower, strings.ToLower(schDB)) { dbScore = 2 }

		for schTbl, schCols := range tables {
			score := dbScore
			if strings.Contains(normLower, strings.ToLower(schTbl)) { score += 3 }
			// Also check if any column name appears in input
			for _, col := range schCols {
				if strings.Contains(normLower, strings.ToLower(col)) { score++ }
			}
			if score > best.score {
				best = candidate{schDB, schTbl, schCols, score}
			}
		}
	}

	if best.score > 0 {
		return best.db, best.tbl, best.cols
	}

	// If only one DB with one table, use it as default
	if len(t.SchemaHint) == 1 {
		for schDB, tables := range t.SchemaHint {
			if len(tables) == 1 {
				for schTbl, schCols := range tables {
					return schDB, schTbl, schCols
				}
			}
			// Multiple tables — pick the one with most column matches
			for schTbl, schCols := range tables {
				for _, col := range schCols {
					if strings.Contains(normLower, strings.ToLower(col)) {
						return schDB, schTbl, schCols
					}
				}
			}
		}
	}

	return "", "", nil
}

// detectTableFuzzy guesses table from common known names in the text.
func (t *Translator) detectTableFuzzy(raw string) (db, table string, cols []string) {
	lower := strings.ToLower(raw)
	knownTables := map[string]string{
		"client": "bank", "clients": "bank", "customer": "bank", "customers": "bank",
		"account": "bank", "accounts": "bank",
		"user": "app", "users": "app",
		"student": "school", "students": "school",
		"employee": "hr", "employees": "hr",
		"order": "shop", "orders": "shop",
		"product": "shop", "products": "shop",
	}
	for tbl, guessDB := range knownTables {
		if strings.Contains(lower, tbl) {
			// Try to match with actual schema
			if t.SchemaHint != nil {
				for schDB, tables := range t.SchemaHint {
					for schTbl, schCols := range tables {
						if strings.EqualFold(schTbl, tbl) || strings.HasPrefix(strings.ToLower(schTbl), tbl) {
							return schDB, schTbl, schCols
						}
					}
				}
			}
			return guessDB, tbl, nil
		}
	}
	return "", "", nil
}

// ─────────────────────────────────────────────────────────────────────────────
// WHERE clause builder — schema-aware, handles numbers + strings
// ─────────────────────────────────────────────────────────────────────────────

func buildWhere(norm string, cols []string) string {
	var conditions []string

	// 1. Explicit "field op value" patterns
	opPatterns := []struct{ pattern, op string }{
		{" > ", ">"}, {" greater than ", ">"}, {" above ", ">"}, {" more than ", ">"},
		{" < ", "<"}, {" less than ", "<"},  {" below ", "<"}, {" under ", "<"},
		{" >= ", ">="}, {" <= ", "<="},
		{" = ", "="},   {" equals ", "="},   {" is ", "="},
		{" like ", "LIKE"}, {" contains ", "LIKE"},
	}

	// Generic column = value from schema
	if len(cols) > 0 {
		for _, col := range cols {
			colL := strings.ToLower(col)
			for _, pat := range opPatterns {
				pattern := " " + colL + pat.pattern
				if idx := strings.Index(norm, pattern); idx >= 0 {
					after := strings.TrimSpace(norm[idx+len(pattern):])
					val   := extractValue(after)
					if val != "" {
						op := pat.op
						formatted := formatValue(val, op)
						conditions = append(conditions, col+" "+op+" "+formatted)
						break
					}
				}
			}
		}
	}

	// 2. City detection — "from Cairo", "in Cairo", "city = Cairo"
	if !hasConditionFor("city", conditions) {
		cityKws := []string{"from ", "in ", "city = ", "city=", "city: "}
		for _, kw := range cityKws {
			if idx := strings.Index(norm, kw); idx >= 0 {
				after := strings.TrimSpace(norm[idx+len(kw):])
				word  := extractNextWord(after)
				if word != "" && !isStopWord(word) && !isNumber(word) {
					conditions = append(conditions, "city = '"+capitalize(word)+"'")
					break
				}
			}
		}
	}

	// 3. Balance / numeric field patterns
	numFields := pickNumericCols(cols)
	if len(numFields) == 0 { numFields = []string{"balance", "amount", "salary", "price", "age"} }
	for _, field := range numFields {
		if hasConditionFor(field, conditions) { continue }
		fieldL := strings.ToLower(field)
		for _, pat := range opPatterns {
			kw := fieldL + pat.pattern
			if idx := strings.Index(norm, kw); idx >= 0 {
				after := strings.TrimSpace(norm[idx+len(kw):])
				num   := extractNumber(after)
				if num != "" {
					conditions = append(conditions, field+" "+pat.op+" "+num)
					break
				}
			}
		}
		// Also try "field number" with implicit >
		if !hasConditionFor(field, conditions) {
			re := regexp.MustCompile(`\b` + regexp.QuoteMeta(fieldL) + `\s+(\d[\d,]*)\b`)
			if m := re.FindStringSubmatch(norm); m != nil {
				conditions = append(conditions, field+" > "+strings.ReplaceAll(m[1], ",", ""))
			}
		}
	}

	// 4. Name LIKE pattern
	if containsAny(norm, []string{"name like", "name contains", "named", "called"}) {
		re := regexp.MustCompile(`(?:named?|called|name (?:like|contains)?)\s+(\w+)`)
		if m := re.FindStringSubmatch(norm); m != nil {
			conditions = append(conditions, "name LIKE '%"+m[1]+"%'")
		}
	}

	// 5. id = value
	idRe := regexp.MustCompile(`\bid\s*=\s*(\S+)`)
	if m := idRe.FindStringSubmatch(norm); m != nil {
		conditions = append(conditions, "id = '"+m[1]+"'")
	}

	// Deduplicate
	seen := map[string]bool{}
	var unique []string
	for _, c := range conditions {
		if !seen[c] { seen[c] = true; unique = append(unique, c) }
	}
	return strings.Join(unique, " AND ")
}

func buildWhereID(norm string) string {
	idRe := regexp.MustCompile(`\bid\s*=\s*(\S+)|\bwhere\s+id\s*=\s*(\S+)`)
	if m := idRe.FindStringSubmatch(norm); m != nil {
		id := m[1]; if id == "" { id = m[2] }
		return "id = '" + id + "'"
	}
	return ""
}

func buildSetClause(norm string, cols []string) string {
	setRe := regexp.MustCompile(`\bset\s+(.+?)(?:\bwhere\b|$)`)
	if m := setRe.FindStringSubmatch(norm); m != nil {
		return strings.TrimSpace(m[1])
	}
	return ""
}

// ─────────────────────────────────────────────────────────────────────────────
// ORDER BY builder
// ─────────────────────────────────────────────────────────────────────────────

func buildOrder(norm string, cols []string) string {
	dir := "ASC"
	if containsAny(norm, []string{"desc", "descending", "highest", "top", "largest", "biggest", "max"}) {
		dir = "DESC"
	}
	if containsAny(norm, []string{"asc", "ascending", "lowest", "smallest", "min"}) {
		dir = "ASC"
	}

	// Explicit "order by col"
	re := regexp.MustCompile(`order\s+by\s+(\w+)`)
	if m := re.FindStringSubmatch(norm); m != nil {
		return m[1] + " " + dir
	}

	// "top N by col"
	re2 := regexp.MustCompile(`(?:top|first|highest|lowest)\s+\d+\s+by\s+(\w+)`)
	if m := re2.FindStringSubmatch(norm); m != nil {
		return m[1] + " " + dir
	}

	// "by col" with direction word
	if containsAny(norm, []string{"desc", "highest", "top", "largest", "asc", "lowest"}) {
		re3 := regexp.MustCompile(`by\s+(\w+)`)
		if m := re3.FindStringSubmatch(norm); m != nil && !isStopWord(m[1]) {
			return m[1] + " " + dir
		}
		// Fall back to numeric column from schema
		for _, col := range pickNumericCols(cols) {
			return col + " " + dir
		}
	}

	return ""
}

// ─────────────────────────────────────────────────────────────────────────────
// LIMIT builder
// ─────────────────────────────────────────────────────────────────────────────

func buildLimit(norm string) string {
	// "top N", "first N", "limit N"
	re := regexp.MustCompile(`(?:top|first|limit|show|get|fetch)\s+(\d+)`)
	if m := re.FindStringSubmatch(norm); m != nil {
		return m[1]
	}
	// "N records", "N results"
	re2 := regexp.MustCompile(`(\d+)\s+(?:record|result|row|entry|item)`)
	if m := re2.FindStringSubmatch(norm); m != nil {
		return m[1]
	}
	return ""
}

// ─────────────────────────────────────────────────────────────────────────────
// Aggregate detection
// ─────────────────────────────────────────────────────────────────────────────

func detectAggregate(norm string, cols []string) (fn, col string) {
	type agg struct{ kws []string; fn string }
	aggs := []agg{
		{[]string{"sum", "total"}, "SUM"},
		{[]string{"avg", "average", "mean"}, "AVG"},
		{[]string{"max", "maximum", "highest", "largest"}, "MAX"},
		{[]string{"min", "minimum", "lowest", "smallest"}, "MIN"},
	}
	for _, a := range aggs {
		for _, kw := range a.kws {
			if strings.Contains(norm, kw) {
				// Try to find column after keyword
				re := regexp.MustCompile(kw + `\s+(?:of\s+)?(\w+)`)
				if m := re.FindStringSubmatch(norm); m != nil && !isStopWord(m[1]) {
					return a.fn, m[1]
				}
				// Use first numeric column from schema
				for _, c := range pickNumericCols(cols) {
					return a.fn, c
				}
				return a.fn, "*"
			}
		}
	}
	return "COUNT", "*"
}

// ─────────────────────────────────────────────────────────────────────────────
// INSERT helpers
// ─────────────────────────────────────────────────────────────────────────────

func extractInsertPairs(norm string, cols []string) []string {
	var pairs []string
	// Pattern: "col=val" or "col = val"
	re := regexp.MustCompile(`(\w+)\s*=\s*(\S+)`)
	for _, m := range re.FindAllStringSubmatch(norm, -1) {
		if !isStopWord(m[1]) {
			pairs = append(pairs, m[1]+"="+m[2])
		}
	}
	return pairs
}

func buildColDefs(norm string, existingCols []string) string {
	if len(existingCols) > 0 {
		var parts []string
		for _, c := range existingCols {
			parts = append(parts, c+":string")
		}
		return strings.Join(parts, ", ")
	}
	return "id:string, name:string, value:string"
}

// ─────────────────────────────────────────────────────────────────────────────
// Helpers
// ─────────────────────────────────────────────────────────────────────────────

func containsAny(s string, kws []string) bool {
	for _, kw := range kws {
		if strings.Contains(s, kw) { return true }
	}
	return false
}

func isStopWord(w string) bool {
	stops := map[string]bool{
		"the": true, "a": true, "an": true, "is": true, "are": true,
		"in": true, "on": true, "at": true, "of": true, "from": true,
		"to": true, "for": true, "with": true, "and": true, "or": true,
		"where": true, "all": true, "that": true, "which": true, "who": true,
		"select": true, "show": true, "get": true, "fetch": true, "list": true,
		"find": true, "records": true, "data": true, "rows": true,
	}
	return stops[strings.ToLower(w)]
}

func isNumber(s string) bool {
	_, err := strconv.ParseFloat(strings.ReplaceAll(s, ",", ""), 64)
	return err == nil
}

func extractNextWord(s string) string {
	s = strings.TrimSpace(s)
	for i, r := range s {
		if !unicode.IsLetter(r) && !unicode.IsDigit(r) && r != '_' {
			if i > 0 { return s[:i] }
			return ""
		}
	}
	return s
}

func extractNumber(s string) string {
	re := regexp.MustCompile(`[\d,]+(?:\.\d+)?`)
	if m := re.FindString(s); m != "" {
		return strings.ReplaceAll(m, ",", "")
	}
	return ""
}

func extractValue(s string) string {
	s = strings.TrimSpace(s)
	if len(s) == 0 { return "" }
	// Quoted string
	if s[0] == '\'' || s[0] == '"' {
		re := regexp.MustCompile(`^['"]([^'"]+)['"]`)
		if m := re.FindStringSubmatch(s); m != nil { return m[1] }
	}
	// Number
	if n := extractNumber(s); n != "" { return n }
	// Word
	return extractNextWord(s)
}

func formatValue(val, op string) string {
	if op == "LIKE" { return "'%" + val + "%'" }
	if isNumber(val) { return val }
	return "'" + capitalize(val) + "'"
}

func capitalize(s string) string {
	if s == "" { return s }
	r := []rune(s)
	r[0] = unicode.ToUpper(r[0])
	return string(r)
}

func collapseSpaces(s string) string {
	re := regexp.MustCompile(`\s+`)
	return strings.TrimSpace(re.ReplaceAllString(s, " "))
}

func hasConditionFor(field string, conditions []string) bool {
	fieldL := strings.ToLower(field)
	for _, c := range conditions {
		if strings.HasPrefix(strings.ToLower(c), fieldL) { return true }
	}
	return false
}

func pickNumericCols(cols []string) []string {
	// heuristic: cols named balance/amount/salary/price/age/score/count
	numHints := []string{"balance", "amount", "salary", "price", "age", "score", "count", "total", "qty", "quantity"}
	var out []string
	for _, c := range cols {
		cL := strings.ToLower(c)
		for _, h := range numHints {
			if strings.Contains(cL, h) { out = append(out, c); break }
		}
	}
	if len(out) == 0 && len(cols) > 0 { out = cols[len(cols)-1:] } // last resort
	return out
}

func extractNewName(norm string, skip []string) string {
	words := strings.Fields(norm)
	for _, w := range words {
		skip_w := false
		for _, s := range skip { if w == s { skip_w = true; break } }
		if !skip_w && !isStopWord(w) && len(w) > 1 { return w }
	}
	return ""
}

// ─────────────────────────────────────────────────────────────────────────────
// Gemini Free Tier
// ─────────────────────────────────────────────────────────────────────────────

type geminiRequest struct {
	Contents []geminiContent `json:"contents"`
}
type geminiContent struct{ Parts []geminiPart `json:"parts"` }
type geminiPart struct{ Text string `json:"text"` }
type geminiResponse struct {
	Candidates []struct {
		Content struct {
			Parts []struct{ Text string `json:"text"` } `json:"parts"`
		} `json:"content"`
	} `json:"candidates"`
	Error *struct{ Message string `json:"message"` } `json:"error,omitempty"`
}

func (t *Translator) translateGemini(input string) *Result {
	prompt := buildNLPPrompt(input, t.SchemaHint)
	reqBody := geminiRequest{Contents: []geminiContent{{Parts: []geminiPart{{Text: prompt}}}}}
	bodyBytes, _ := json.Marshal(reqBody)

	url := fmt.Sprintf("https://generativelanguage.googleapis.com/v1beta/models/gemini-pro:generateContent?key=%s", t.GeminiKey)
	httpReq, err := http.NewRequest("POST", url, bytes.NewReader(bodyBytes))
	if err != nil { return nil }
	httpReq.Header.Set("Content-Type", "application/json")

	client := &http.Client{Timeout: 15 * time.Second}
	resp, err := client.Do(httpReq)
	if err != nil { return nil }
	defer resp.Body.Close()

	data, _ := io.ReadAll(resp.Body)
	var gr geminiResponse
	if err := json.Unmarshal(data, &gr); err != nil { return nil }
	if gr.Error != nil || len(gr.Candidates) == 0 { return nil }
	if len(gr.Candidates[0].Content.Parts) == 0 { return nil }

	return parseAIResponse(gr.Candidates[0].Content.Parts[0].Text, input)
}

// ─────────────────────────────────────────────────────────────────────────────
// Anthropic Claude
// ─────────────────────────────────────────────────────────────────────────────

type anthropicRequest struct {
	Model     string             `json:"model"`
	MaxTokens int                `json:"max_tokens"`
	Messages  []anthropicMessage `json:"messages"`
	System    string             `json:"system"`
}
type anthropicMessage struct {
	Role    string `json:"role"`
	Content string `json:"content"`
}
type anthropicResponse struct {
	Content []struct {
		Type string `json:"type"`
		Text string `json:"text"`
	} `json:"content"`
	Error *struct{ Message string `json:"message"` } `json:"error,omitempty"`
}

func (t *Translator) translateClaude(input string) *Result {
	prompt := buildNLPPrompt(input, t.SchemaHint)
	reqBody := anthropicRequest{
		Model:     "claude-sonnet-4-20250514",
		MaxTokens: 512,
		System:    nlpSystemPrompt,
		Messages:  []anthropicMessage{{Role: "user", Content: prompt}},
	}
	bodyBytes, _ := json.Marshal(reqBody)

	httpReq, err := http.NewRequest("POST", "https://api.anthropic.com/v1/messages", bytes.NewReader(bodyBytes))
	if err != nil { return nil }
	httpReq.Header.Set("Content-Type", "application/json")
	httpReq.Header.Set("x-api-key", t.APIKey)
	httpReq.Header.Set("anthropic-version", "2023-06-01")

	client := &http.Client{Timeout: 20 * time.Second}
	resp, err := client.Do(httpReq)
	if err != nil { return nil }
	defer resp.Body.Close()

	data, _ := io.ReadAll(resp.Body)
	var ar anthropicResponse
	if err := json.Unmarshal(data, &ar); err != nil { return nil }
	if ar.Error != nil || len(ar.Content) == 0 { return nil }

	return parseAIResponse(ar.Content[0].Text, input)
}

// ─────────────────────────────────────────────────────────────────────────────
// Shared AI helpers
// ─────────────────────────────────────────────────────────────────────────────

func buildNLPPrompt(input string, schema map[string]map[string][]string) string {
	var sb strings.Builder
	if schema != nil && len(schema) > 0 {
		sb.WriteString("DATABASE SCHEMA:\n")
		for db, tables := range schema {
			for tbl, cols := range tables {
				sb.WriteString(fmt.Sprintf("  %s.%s (columns: %s)\n", db, tbl, strings.Join(cols, ", ")))
			}
		}
		sb.WriteString("\n")
	}
	sb.WriteString("USER REQUEST:\n")
	sb.WriteString(input)
	return sb.String()
}

func parseAIResponse(text, input string) *Result {
	// Strip markdown fences
	text = strings.TrimSpace(text)
	text = strings.TrimPrefix(text, "```json")
	text = strings.TrimPrefix(text, "```")
	text = strings.TrimSuffix(text, "```")
	text = strings.TrimSpace(text)

	var parsed struct {
		Query       string `json:"query"`
		Confidence  string `json:"confidence"`
		Explanation string `json:"explanation"`
		Blocked     bool   `json:"blocked"`
	}
	if err := json.Unmarshal([]byte(text), &parsed); err != nil {
		// Fallback: treat entire text as SQL
		return &Result{Input: input, Query: strings.TrimSpace(text),
			Confidence: "medium", Explanation: "AI generated"}
	}
	return &Result{
		Input:       input,
		Query:       parsed.Query,
		Confidence:  parsed.Confidence,
		Explanation: parsed.Explanation,
		Blocked:     parsed.Blocked,
	}
}

const nlpSystemPrompt = `You are an expert SQL translator for a distributed database system called DistributedDB.

TASK: Convert any natural language input (Arabic, English, or mixed) into a valid SQL query.

SUPPORTED SQL SYNTAX:
- SELECT * FROM db.table [WHERE conditions] [ORDER BY col [DESC]] [LIMIT n]
- SELECT COUNT(*) | SUM(col) | AVG(col) | MAX(col) | MIN(col) FROM db.table [WHERE ...]
- INSERT INTO db.table (col1=val1, col2=val2, ...)
- UPDATE db.table SET col=val WHERE id = <id>
- DELETE FROM db.table WHERE id = <id>
- SHOW DATABASES
- SHOW TABLES FROM db
- CREATE DATABASE dbname
- CREATE TABLE db.table (col1:string, col2:int, col3:float)
- DROP DATABASE dbname  |  DROP TABLE db.table

ARABIC EXAMPLES:
- "هات كل السجلات" → SELECT * FROM <table>
- "اعرض العملاء في القاهرة" → SELECT * FROM bank.client WHERE city = 'Cairo'
- "كم عدد العملاء؟" → SELECT COUNT(*) FROM bank.client
- "أكبر 10 أرصدة" → SELECT * FROM bank.client ORDER BY balance DESC LIMIT 10
- "اعرض كل قواعد البيانات" → SHOW DATABASES

ENGLISH EXAMPLES:
- "customers from Cairo with balance above 100000" → SELECT * FROM bank.client WHERE city = 'Cairo' AND balance > 100000
- "top 5 by salary descending" → SELECT * FROM db.table ORDER BY salary DESC LIMIT 5
- "how many records?" → SELECT COUNT(*) FROM db.table

RULES:
1. Use schema if provided — exact db.table.column names
2. String values in WHERE: single quotes — WHERE city = 'Cairo'
3. Numeric values: no quotes — WHERE balance > 100000
4. Confidence: "high" = clear + schema match, "medium" = likely correct, "low" = ambiguous
5. Block ONLY bulk DELETE/DROP ALL without explicit identifier — set blocked:true

RESPOND ONLY WITH VALID JSON (no markdown fences):
{"query":"<SQL>","confidence":"high|medium|low","explanation":"<brief>","blocked":false}`
