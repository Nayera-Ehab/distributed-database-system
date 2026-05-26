# DistributedDB v2.0 — Professional Distributed Database System

A fully functional distributed database with master-slave replication, intelligent sharding, dynamic SQL engine, and Natural Language Query support.

---

## 🚀 Quick Start

### Run Master Only (single node)
```bash
./bin/master                          # Linux
bin\master.exe                        # Windows
```
Open browser: **http://localhost:9090**

### Run Full Cluster (master + 2 slaves)
```bash
./scripts/start_cluster.sh            # Linux/Mac
# Windows: run each .bat in separate terminals
```

---

## 🏗️ Architecture

```
┌─────────────────────────────────────────────────────┐
│                    MASTER NODE                       │
│   Holds FULL dataset · Accepts ALL writes           │
│   Replicates to slaves with shard routing           │
│   Port: 9090 · Web UI at http://localhost:9090      │
└────────────────┬─────────────────┬──────────────────┘
                 │                 │
    ┌────────────▼───┐   ┌────────▼────────┐
    │   SLAVE-1       │   │   SLAVE-2       │
    │  Shard A only   │   │  Shard B only   │
    │  Port: 9091     │   │  Port: 9092     │
    └─────────────────┘   └─────────────────┘
```

### Key Architecture Decisions
| Problem | Solution |
|---------|----------|
| Data duplication (3000 → 6000) | Shard-aware replication: slaves receive only their partition |
| Static hardcoded UI | Dynamic schema discovery via `/schema` endpoint |
| Limited query engine | Full SQL engine: WHERE, AND/OR, LIKE, ORDER BY, LIMIT, aggregates |
| No sharding validation | Pre-validation: requires real DB + table + column |
| Paid-only NLP | Rule-based (free) + Gemini free tier + Claude API optional |

---

## 📡 API Reference

| Endpoint | Method | Description |
|----------|--------|-------------|
| `/query` | POST | Execute any SQL query |
| `/nlp` | POST | Natural language → SQL → execute |
| `/nlp/config` | GET/POST | Get/set NLP API keys |
| `/schema` | GET | Full dynamic schema with row counts |
| `/import` | POST | Bulk import CSV / SQL / JSON |
| `/sharding` | GET/POST | List / configure sharding |
| `/sharding/reshard` | POST | Re-distribute data to slaves |
| `/cluster` | GET | Cluster topology |
| `/register` | POST | Register a slave with master |
| `/health` | GET | Node health check |
| `/info` | GET | Node information |

---

## 🔍 SQL Engine — Supported Syntax

```sql
-- DDL
CREATE DATABASE mydb
DROP DATABASE mydb
CREATE TABLE mydb.users (name:string, age:int, balance:float)
DROP TABLE mydb.users
SHOW DATABASES
SHOW TABLES FROM mydb

-- SELECT with full filtering
SELECT * FROM mydb.users
SELECT name, city FROM mydb.users
SELECT * FROM mydb.users WHERE city = Cairo
SELECT * FROM mydb.users WHERE balance > 100000 AND city = Cairo
SELECT * FROM mydb.users WHERE name LIKE %Ali%
SELECT * FROM mydb.users ORDER BY balance DESC
SELECT * FROM mydb.users ORDER BY name ASC LIMIT 10
SELECT * FROM mydb.users WHERE age >= 25 AND age <= 40

-- Aggregates
SELECT COUNT(*) FROM mydb.users
SELECT SUM(balance) FROM mydb.users WHERE city = Cairo
SELECT AVG(balance) FROM mydb.users
SELECT MAX(balance) FROM mydb.users
SELECT MIN(age) FROM mydb.users

-- DML
INSERT INTO mydb.users (name=Ahmed, city=Cairo, balance=50000, age=30)
UPDATE mydb.users SET balance=100000 WHERE id = <record_id>
DELETE FROM mydb.users WHERE id = <record_id>
```

---

## 🧠 Natural Language Queries (Arabic + English)

The NLP engine works in 3 tiers:

| Engine | Cost | Setup |
|--------|------|-------|
| Rule-based | Free, offline | Zero setup |
| Gemini | Free (quota) | Get key at ai.google.dev |
| Claude AI | Paid | Enter Anthropic API key |

### Example queries:
```
هات كل العملاء من القاهرة اللي رصيدهم أكبر من 100000
Show all users where balance is greater than 50000
كم عدد المستخدمين في الإسكندرية؟
Get top 10 users ordered by balance descending
اعرض قواعد البيانات
```

---

## ⚡ Sharding — How It Works

1. **Master** holds **ALL data** (zero duplication)
2. Configure sharding: choose DB, table, column, strategy
3. System validates that DB and table exist before applying
4. Slaves receive **only their assigned partition**
5. New inserts are routed to the correct slave automatically

### Strategies
- **By Value**: each unique column value → one node
- **By Range**: alphabetical/numeric range split
- **Round Robin**: hash-based even distribution

---

## 📥 Import

Supports bulk import via the **Import** tab or API:
- **CSV**: first row = headers, auto-creates table
- **SQL**: executes CREATE/INSERT statements
- **JSON**: array of objects, keys = columns

After import, master automatically reshards data to all connected slaves.

---

## 🔧 Command Line Options

```
master --id <id> --port <port> --data <dir> --web <dir>
slave  --id <id> --port <port> --master <url> --data <dir>

Defaults:
  master: id=master-1  port=9090  data=./data/master  web=./web
  slave:  id=slave-1   port=9091  master=http://localhost:9090
```

---

## 📁 Project Structure

```
distributed-db/
├── bin/            # Compiled binaries (master, slave, .exe)
├── cmd/
│   ├── master/     # Master node entry point
│   └── slave/      # Slave node entry point
├── internal/
│   ├── storage/    # Storage engine (models, CRUD, persistence)
│   ├── query/      # Dynamic SQL parser + executor
│   ├── replication/# Shard-aware replication manager
│   ├── sharding/   # Sharding strategies and record assignment
│   ├── nlp/        # NLP: rule-based + Gemini + Claude
│   ├── server/     # HTTP handlers, import, promote
│   └── logger/     # Structured logging
├── web/
│   └── templates/  # index.html — fully dynamic UI
├── scripts/        # Start scripts (Linux + Windows)
├── data/           # Persistent storage (auto-created)
└── logs/           # Log files (auto-created)
```
