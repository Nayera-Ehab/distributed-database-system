// cmd/importer/main.go
// =====================
// يقرأ ملف bank_row_by_row.sql ويعمل import لكل الـ records
// في الـ Distributed Database عبر الـ HTTP API
//
// الاستخدام:
//   go run ./cmd/importer --master http://localhost:9090 --file bank_row_by_row.sql
//   أو بعد البناء:
//   bin\importer.exe --master http://localhost:9090 --file bank_row_by_row.sql

package main

import (
	"bufio"
	"bytes"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"log"
	"net/http"
	"os"
	"regexp"
	"strings"
	"time"
)

// ── إعدادات ──────────────────────────────────────────────────────────────────
const (
	dbName    = "bank"
	tableName = "client"
)

// الـ columns بترتيبها في ملف الـ SQL
var columnNames = []string{
	"name", "national_id", "phone", "email",
	"gender", "birth_date", "city", "address",
	"account_type", "balance", "created_at",
}

// ── Entry Point ───────────────────────────────────────────────────────────────
func main() {
	masterURL := flag.String("master", "http://localhost:9090", "Master node URL")
	sqlFile   := flag.String("file", "bank_row_by_row.sql", "Path to SQL file")
	batchLog  := flag.Int("batch", 100, "Log progress every N records")
	flag.Parse()

	printBanner(*masterURL, *sqlFile)

	client := &http.Client{Timeout: 10 * time.Second}

	// ── Step 1: تأكد إن الـ Master شغال ──────────────────────────────────────
	fmt.Printf("\n[1/4] Checking master at %s...\n", *masterURL)
	if err := checkHealth(client, *masterURL); err != nil {
		log.Fatalf("      ✗ Cannot reach master: %v\n      تأكد إن الـ Master شغال", err)
	}
	fmt.Println("      ✓ Master is online")

	// ── Step 2: اعمل الـ Database ─────────────────────────────────────────────
	fmt.Printf("\n[2/4] Creating database '%s'...\n", dbName)
	res := sendQuery(client, *masterURL, "CREATE DATABASE "+dbName)
	if res.Success || strings.Contains(res.Message, "already exists") {
		fmt.Printf("      ✓ Database '%s' ready\n", dbName)
	} else {
		fmt.Printf("      ⚠ %s\n", res.Message)
	}

	// ── Step 3: اعمل الـ Table ────────────────────────────────────────────────
	fmt.Printf("\n[3/4] Creating table '%s'...\n", tableName)
	createQ := fmt.Sprintf(
		"CREATE TABLE %s.%s (name:string, national_id:string, phone:string, "+
			"email:string, gender:string, birth_date:string, city:string, "+
			"address:string, account_type:string, balance:string, created_at:string)",
		dbName, tableName,
	)
	res = sendQuery(client, *masterURL, createQ)
	if res.Success || strings.Contains(res.Message, "already exists") {
		fmt.Printf("      ✓ Table '%s' ready\n", tableName)
	} else {
		fmt.Printf("      ⚠ %s\n", res.Message)
	}

	// ── Step 4: اقرأ الـ SQL file وعمل INSERT ────────────────────────────────
	fmt.Printf("\n[4/4] Importing from '%s'...\n", *sqlFile)
	f, err := os.Open(*sqlFile)
	if err != nil {
		log.Fatalf("      ✗ Cannot open file: %v", err)
	}
	defer f.Close()

	var inserted, skipped, errors int
	tStart := time.Now()

	scanner := bufio.NewScanner(f)
	scanner.Buffer(make([]byte, 1024*1024), 1024*1024) // 1MB buffer per line

	lineNum := 0
	for scanner.Scan() {
		line := strings.TrimSpace(scanner.Text())
		lineNum++

		if !strings.HasPrefix(strings.ToUpper(line), "INSERT INTO") {
			continue
		}

		data, err := parseInsertLine(line)
		if err != nil || len(data) == 0 {
			skipped++
			continue
		}

		query := buildInsertQuery(data)
		result := sendQuery(client, *masterURL, query)

		if result.Success {
			inserted++
		} else {
			errors++
			if errors <= 3 {
				fmt.Printf("      ⚠ Row %d error: %s\n", lineNum, truncate(result.Message, 70))
			}
		}

		total := inserted + errors
		if total%*batchLog == 0 {
			elapsed := time.Since(tStart).Seconds()
			rate := float64(total) / elapsed
			fmt.Printf("      → %4d processed  |  %4d ok  |  %d err  |  %.0f rec/s\n",
				total, inserted, errors, rate)
		}
	}

	elapsed := time.Since(tStart)
	printSummary(inserted, skipped, errors, elapsed, *masterURL)
}

// ── HTTP helpers ──────────────────────────────────────────────────────────────

type queryResult struct {
	Success bool   `json:"success"`
	Message string `json:"message"`
}

func sendQuery(client *http.Client, masterURL, query string) queryResult {
	body, _ := json.Marshal(map[string]string{"query": query})
	resp, err := client.Post(masterURL+"/query", "application/json", bytes.NewReader(body))
	if err != nil {
		return queryResult{false, err.Error()}
	}
	defer resp.Body.Close()
	data, _ := io.ReadAll(resp.Body)
	var result queryResult
	json.Unmarshal(data, &result)
	return result
}

func checkHealth(client *http.Client, masterURL string) error {
	resp, err := client.Get(masterURL + "/health")
	if err != nil {
		return err
	}
	resp.Body.Close()
	if resp.StatusCode != 200 {
		return fmt.Errorf("HTTP %d", resp.StatusCode)
	}
	return nil
}

// ── SQL Parser ────────────────────────────────────────────────────────────────

// parseInsertLine يحلل سطر INSERT ويرجع map[column]value
func parseInsertLine(line string) (map[string]string, error) {
	// استخرج الـ VALUES(...) الجزء
	re := regexp.MustCompile(`(?i)VALUES\s*\((.+)\)\s*;`)
	match := re.FindStringSubmatch(line)
	if match == nil {
		return nil, fmt.Errorf("no VALUES found")
	}

	vals := smartSplit(match[1])
	if len(vals) != len(columnNames) {
		return nil, fmt.Errorf("column count mismatch: got %d expected %d", len(vals), len(columnNames))
	}

	data := make(map[string]string, len(columnNames))
	for i, col := range columnNames {
		val := strings.TrimSpace(vals[i])
		// شيل الـ single quotes
		if len(val) >= 2 && val[0] == '\'' && val[len(val)-1] == '\'' {
			val = val[1 : len(val)-1]
		}
		// استبدل ' بـ ' عادية
		val = strings.ReplaceAll(val, "\\'", "'")
		// شيل NULL
		if strings.ToUpper(val) == "NULL" {
			val = ""
		}
		// شيل الفواصل العشرية اللي ممكن تسبب مشكلة في الـ query parser
		// نحافظ على الـ value كما هي — الـ storage بيتعامل معاها كـ string
		data[col] = val
	}
	return data, nil
}

// smartSplit يقسم CSV مع احترام الـ single quotes
func smartSplit(s string) []string {
	var result []string
	var cur strings.Builder
	inQuote := false
	escape := false

	for _, ch := range s {
		switch {
		case escape:
			cur.WriteRune(ch)
			escape = false
		case ch == '\\':
			cur.WriteRune(ch)
			escape = true
		case ch == '\'' && !inQuote:
			inQuote = true
			cur.WriteRune(ch)
		case ch == '\'' && inQuote:
			inQuote = false
			cur.WriteRune(ch)
		case ch == ',' && !inQuote:
			result = append(result, cur.String())
			cur.Reset()
		default:
			cur.WriteRune(ch)
		}
	}
	if cur.Len() > 0 {
		result = append(result, cur.String())
	}
	return result
}

// buildInsertQuery يبني الـ INSERT query بصيغة المشروع
func buildInsertQuery(data map[string]string) string {
	pairs := make([]string, 0, len(columnNames))
	for _, col := range columnNames {
		val := data[col]
		// استبدل = في الـ value بـ ~ عشان متتلخبطش مع الـ parser
		val = strings.ReplaceAll(val, "=", "-")
		// استبدل الفاصلة بـ ؛ عشان متتلخبطش مع الـ pairs separator
		val = strings.ReplaceAll(val, ",", ";")
		pairs = append(pairs, fmt.Sprintf("%s=%s", col, val))
	}
	return fmt.Sprintf("INSERT INTO %s.%s (%s)", dbName, tableName, strings.Join(pairs, ", "))
}

func truncate(s string, n int) string {
	if len(s) <= n {
		return s
	}
	return s[:n] + "…"
}

func printBanner(master, file string) {
	fmt.Println("╔═══════════════════════════════════════════════════╗")
	fmt.Println("║     DistributedDB — Bank Data Importer            ║")
	fmt.Println("╠═══════════════════════════════════════════════════╣")
	fmt.Printf( "║  Master : %-40s ║\n", master)
	fmt.Printf( "║  File   : %-40s ║\n", file)
	fmt.Printf( "║  DB     : %-40s ║\n", dbName+"."+tableName)
	fmt.Println("╚═══════════════════════════════════════════════════╝")
}

func printSummary(inserted, skipped, errors int, elapsed time.Duration, master string) {
	fmt.Println("\n╔═══════════════════════════════════════════════════╗")
	fmt.Println("║                 ✅ Import Complete!               ║")
	fmt.Println("╠═══════════════════════════════════════════════════╣")
	fmt.Printf( "║  Inserted : %-37d ║\n", inserted)
	fmt.Printf( "║  Skipped  : %-37d ║\n", skipped)
	fmt.Printf( "║  Errors   : %-37d ║\n", errors)
	fmt.Printf( "║  Time     : %-37s ║\n", elapsed.Round(time.Millisecond).String())
	fmt.Println("╠═══════════════════════════════════════════════════╣")
	fmt.Printf( "║  Open : %-42s ║\n", master)
	fmt.Printf( "║  Run  : SELECT * FROM bank.client%-16s ║\n", "")
	fmt.Println("╚═══════════════════════════════════════════════════╝")
}
