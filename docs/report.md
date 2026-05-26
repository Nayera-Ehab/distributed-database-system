# Final Report: Distributed Database System in Go

**Course**: Distributed Databases  
**Team Size**: 4 members  
**Language**: Go (Golang)  
**Submission**: Full source code + Web UI + Bonus features

---

## 1. Overview

This project implements a **distributed database management system** built entirely from scratch in Go. The system supports a minimum of three communicating nodes (one master and two slaves), a SQL-like query language, automatic data replication, JSON-backed persistence, and a professional browser-based management UI.

Both required features and all bonus objectives were implemented:

- ✅ 3-node cluster over HTTP
- ✅ Dynamic database and table creation
- ✅ Full CRUD on all nodes
- ✅ Master-to-slave replication
- ✅ **Bonus**: Automatic fault tolerance / leader promotion
- ✅ **Bonus**: Web GUI (single-page application)

---

## 2. Architecture

### 2.1 Node Roles

The system uses a **master-slave** topology:

**Master node** is the sole writer. It accepts all DDL operations (`CREATE DATABASE`, `DROP DATABASE`, `CREATE TABLE`, `DROP TABLE`) and all DML write operations (`INSERT`, `UPDATE`, `DELETE`). After each successful write, it replicates the operation to every registered slave. The master also serves the Web UI.

**Slave nodes** are read replicas. They handle `SELECT` and `SEARCH` queries locally, providing horizontal read scalability. They receive and apply replication operations from the master asynchronously. Each slave registers itself with the master at startup.

### 2.2 Communication

All inter-node communication uses **HTTP/1.1 with JSON payloads**. We chose HTTP over raw TCP for three reasons:

1. Easy to debug with standard tools (`curl`, browser)
2. Naturally supports CORS for the web UI
3. Built-in connection management via Go's `net/http` standard library

Key endpoints:

| Endpoint | Purpose |
|----------|---------|
| `POST /query` | Execute a query |
| `POST /replicate` | Receive a replicated operation (slaves) |
| `POST /register` | Slave self-registration with master |
| `GET /cluster` | Live cluster status |
| `GET /health` | Liveness probe |

### 2.3 Storage Engine

Each node maintains an **in-memory storage engine** backed by JSON file snapshots. The engine (`internal/storage/models.go`) is fully thread-safe using `sync.RWMutex`.

Data hierarchy:

```
Engine
 └── Database (map[string]*Database)
       └── Table  (map[string]*Table)
             └── Record ([]Record)
```

Every write operation persists the affected database to a `.json` file in the node's data directory. On restart, all database files are automatically loaded from disk, providing **persistence across node restarts**.

---

## 3. Query Language

We designed a simple SQL-like language parsed entirely in Go (no external parser libraries). Supported syntax:

```
CREATE DATABASE name
DROP DATABASE name
CREATE TABLE db.table (col:type, ...)
DROP TABLE db.table
INSERT INTO db.table (col=val, ...)
SELECT * FROM db.table [WHERE col = val]
UPDATE db.table SET col=val WHERE id = id
DELETE FROM db.table WHERE id = id
SHOW DATABASES
SHOW TABLES FROM db
```

Column types supported: `string`, `int`, `float`, `bool`, `date`  
Column modifiers: `:pk` (primary key), `:notnull`, `:unique`

The parser (`internal/query/parser.go`) uses prefix-matching and string tokenization. The executor then dispatches to the appropriate storage engine method. Master-only operations are gated by an `isMaster` flag.

---

## 4. Replication

Replication is **operation-based** (also called logical replication). Every write on the master is converted into a typed `Operation` struct and broadcast to all registered slaves:

```go
type Operation struct {
    Type      OperationType   // CREATE_DB, INSERT, UPDATE, etc.
    Database  string
    Table     string
    Payload   map[string]interface{}
    Snapshot  *Database       // used for full syncs
    Timestamp time.Time
    MasterID  string
}
```

**Async fanout**: the master enqueues operations into a buffered channel (`chan Operation`). A background goroutine drains the channel and concurrently sends each operation to every slave via `POST /replicate`.

**Full snapshot on join**: when a slave registers, the master immediately sends a complete snapshot of every existing database. This ensures new or rejoining slaves receive all historical data, not just future operations.

**Health monitoring**: the replication manager pings slaves every 5 seconds and marks them as alive or dead. Dead slaves are skipped during broadcasts and recover automatically when they come back online.

---

## 5. Fault Tolerance (Bonus)

Each slave runs a background goroutine that polls `GET /health` on the master every 5 seconds. If the master fails to respond for **3 consecutive checks** (approximately 15 seconds), the slave **promotes itself to master**:

1. Sets `IsMaster = true`
2. Creates a new `replication.Manager` to push changes to remaining slaves
3. Switches its executor to master-mode (allowing write operations)
4. Logs a promotion notice with instructions for other slaves to re-register

This implements a basic **single-leader election** without coordination overhead. In a production system this would be replaced by a consensus algorithm such as Raft or Paxos, but for this project it demonstrates the core concept clearly.

---

## 6. Web GUI (Bonus)

The web UI is a single-page application (`web/templates/index.html`) served directly by the master node. It requires no external frameworks or build tools.

Key features:
- **Live cluster panel** — shows all nodes with health indicators (green/red)
- **Database tree** — expandable list of databases and their tables
- **Query editor** — multi-line editor with Ctrl+Enter shortcut
- **Quick-action chips** — one-click query templates for every operation
- **Results table** — paginated, with Copy ID and Delete buttons per row
- **Query history** — clickable history of past 50 queries
- **SQL reference sidebar** — inline documentation
- **Node targeting** — switch query target between master and any slave

The UI polls `/cluster` every 8 seconds to keep the node status current.

---

## 7. Design Choices & Trade-offs

| Choice | Rationale | Trade-off |
|--------|-----------|-----------|
| HTTP over TCP | Simpler, tool-friendly, supports CORS | Higher overhead than binary TCP |
| JSON persistence | Human-readable, no dependencies | Slower than binary formats (e.g. protobuf) |
| Async replication | Master writes return immediately | Brief window of slave inconsistency |
| In-memory reads | O(1) DB lookup, fast queries | Limited by RAM; no indexing |
| No external libs | Demonstrates Go fundamentals | Must implement more boilerplate |

---

## 8. Challenges

**Thread safety**: multiple goroutines (HTTP handlers, replication worker, health checker) access the storage engine concurrently. We solved this with `sync.RWMutex`, using read locks for queries and write locks for mutations.

**Query parsing**: building a hand-written parser for a SQL-like language required careful string tokenization, particularly for nested structures like column definitions with modifiers (`name:string:pk`).

**Snapshot consistency**: sending a full database snapshot while writes are still happening required acquiring a read lock and doing a deep copy via JSON round-trip, ensuring the snapshot is point-in-time consistent.

**CORS for Web UI**: the browser enforces same-origin policy. We added `Access-Control-Allow-Origin: *` headers to all API responses so the UI can query any node (including slaves on different ports) directly from the browser.

---

## 9. Conclusion

This project successfully demonstrates the core concepts of distributed databases: node communication, dynamic schema management, replication, and fault tolerance — all implemented in Go without external database libraries. The addition of a full web UI makes the system immediately usable and demonstrable. All required features and both bonus objectives were completed.

---

*Report — Distributed Databases Course*
