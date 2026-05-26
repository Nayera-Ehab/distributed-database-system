#!/bin/bash
# scripts/demo.sh — runs a full demo of all features against the running cluster

BASE="http://localhost:8080"
GREEN='\033[0;32m'; CYAN='\033[0;36m'; YELLOW='\033[1;33m'; NC='\033[0m'

run() {
  local label="$1"; local query="$2"
  echo -e "${YELLOW}▶ $label${NC}"
  echo -e "  ${CYAN}$query${NC}"
  result=$(curl -sf -X POST "$BASE/query" \
    -H "Content-Type: application/json" \
    -d "{\"query\": \"$query\"}")
  echo "  $(echo "$result" | python3 -m json.tool 2>/dev/null || echo "$result")"
  echo ""
}

echo -e "${GREEN}═══ DistributedDB Demo ═══${NC}"
echo ""

run "Create database" "CREATE DATABASE school"
run "Create students table" "CREATE TABLE school.students (name:string, age:int, grade:string)"
run "Create courses table"  "CREATE TABLE school.courses (title:string, credits:int)"
run "Show tables" "SHOW TABLES FROM school"

run "Insert student 1" "INSERT INTO school.students (name=Alice, age=20, grade=A)"
run "Insert student 2" "INSERT INTO school.students (name=Bob,   age=22, grade=B)"
run "Insert student 3" "INSERT INTO school.students (name=Carol, age=19, grade=A)"

run "Insert course 1" "INSERT INTO school.courses (title=Mathematics, credits=4)"
run "Insert course 2" "INSERT INTO school.courses (title=Physics, credits=3)"

run "Select all students" "SELECT * FROM school.students"
run "Search by grade A"   "SELECT * FROM school.students WHERE grade = A"

# Grab an ID from select to test update/delete
echo -e "${YELLOW}▶ Get first record ID${NC}"
RESP=$(curl -sf -X POST "$BASE/query" -H "Content-Type: application/json" -d '{"query":"SELECT * FROM school.students"}')
ID=$(echo "$RESP" | python3 -c "import sys,json; r=json.load(sys.stdin); print(r['records'][0]['id'])" 2>/dev/null)
echo "  First ID: $ID"
echo ""

if [ -n "$ID" ]; then
  run "Update Alice's grade" "UPDATE school.students SET grade=A+ WHERE id = $ID"
  run "Verify update"        "SELECT * FROM school.students WHERE grade = A+"
fi

echo -e "${GREEN}═══ Verify Replication on Slave-1 ═══${NC}"
SLAVE="http://localhost:8081"
echo -e "${YELLOW}▶ Select from slave-1${NC}"
curl -sf -X POST "$SLAVE/query" -H "Content-Type: application/json" \
  -d '{"query":"SELECT * FROM school.students"}' | python3 -m json.tool 2>/dev/null
echo ""

echo -e "${GREEN}═══ Cluster Status ═══${NC}"
curl -sf "$BASE/cluster" | python3 -m json.tool 2>/dev/null
echo ""
echo -e "${GREEN}Demo complete!${NC}"
