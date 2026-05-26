// cmd/slave/main.go — Slave node entry point with correct two-phase election.
//
// KEY RULES:
//   1. Only ONE slave becomes master after election (the one with highest score)
//   2. Old master returning → always becomes slave (POST /demote)
//   3. Any node re-joining → always slave until elected
//   4. UI auto-updates via GET /info polling (is_master field)
package main

import (
	"bytes"
	"encoding/json"
	"flag"
	"log"
	"net/http"
	"os"
	"path/filepath"
	"time"

	"distributed-db/internal/logger"
	"distributed-db/internal/server"
	"distributed-db/internal/storage"
)

func main() {
	id         := flag.String("id",     getEnv("NODE_ID",      "slave-1"),               "unique node ID")
	port       := flag.String("port",   getEnv("PORT",         "8081"),                  "HTTP listen port")
	host       := flag.String("host",   getEnv("HOST",         "localhost"),              "hostname/IP for self-registration")
	dataDir    := flag.String("data",   getEnv("DATA_DIR",     "./data/slave-1"),         "storage directory")
	masterAddr := flag.String("master", getEnv("MASTER_ADDR",  "http://localhost:9090"),  "initial master address")
	logsDir    := flag.String("logs",   getEnv("LOGS_DIR",     "./logs"),                 "logs directory")
	webDir     := flag.String("web",    getEnv("WEB_DIR",      "./web"),                  "web UI directory")
	flag.Parse()

	address := "http://" + *host + ":" + *port

	log.Printf("╔══════════════════════════════════════╗")
	log.Printf("║   DISTRIBUTED-DB  ·  SLAVE NODE       ║")
	log.Printf("╠══════════════════════════════════════╣")
	log.Printf("║  ID      : %-26s ║", *id)
	log.Printf("║  Address : %-26s ║", address)
	log.Printf("║  Master  : %-26s ║", *masterAddr)
	log.Printf("╚══════════════════════════════════════╝")

	engine, err := storage.NewEngine(*dataDir, *id)
	if err != nil { log.Fatalf("storage: %v", err) }

	lg, err := logger.New(*logsDir, *id)
	if err != nil { log.Fatalf("logger: %v", err) }
	defer lg.Close()

	node := server.NewNode(*id, address, false, engine, *masterAddr, lg)

	mux := http.NewServeMux()
	node.RegisterRoutes(mux)

	// ── UI: serve slave.html for "/" — UI polls /info and auto-switches if promoted ──
	slaveTemplate := filepath.Join(*webDir, "slave-templates", "slave.html")
	mux.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/" || r.URL.Path == "/index.html" {
			http.ServeFile(w, r, slaveTemplate)
			return
		}
		http.NotFound(w, r)
	})

	go func() {
		log.Printf("[Slave %s] Listening on :%s", *id, *port)
		if err := http.ListenAndServe(":"+*port, mux); err != nil {
			log.Fatalf("server: %v", err)
		}
	}()

	time.Sleep(500 * time.Millisecond)

	// Register with master — also gets list of peer slaves for elections
	registerWithMaster(*id, address, *masterAddr)

	// Watch master health — trigger two-phase election on failure
	go watchMaster(node, *masterAddr)

	select {}
}

func registerWithMaster(id, ownAddress, masterAddr string) {
	body, _ := json.Marshal(map[string]string{
		"id":      id,
		"address": ownAddress,
	})

	client := &http.Client{Timeout: 6 * time.Second}
	for attempt := 1; attempt <= 12; attempt++ {
		resp, err := client.Post(masterAddr+"/register", "application/json", bytes.NewReader(body))
		if err == nil && resp != nil && resp.StatusCode == 200 {
			// Parse peer list from master response for election use
			var reply struct {
				Peers []string `json:"peers"`
			}
			if decErr := json.NewDecoder(resp.Body).Decode(&reply); decErr == nil {
				for _, peer := range reply.Peers {
					server.AddPeer(peer) // ✅ populate peer list for elections
				}
				log.Printf("[Slave %s] Registered ✓ — %d peer(s) known", id, len(reply.Peers))
			}
			resp.Body.Close()
			return
		}
		if resp != nil {
			resp.Body.Close()
		}
		wait := time.Duration(attempt) * 2 * time.Second
		log.Printf("[Slave %s] Register attempt %d failed, retry in %s…", id, attempt, wait)
		time.Sleep(wait)
	}
	log.Printf("[Slave %s] WARNING: Could not register — standalone mode", id)
}

// watchMaster polls master health. 3 consecutive failures → two-phase election.
// After election, only the WINNER promotes itself. All others stay slaves.
func watchMaster(node *server.Node, masterAddr string) {
	consecutiveFails := 0
	ticker := time.NewTicker(5 * time.Second)
	defer ticker.Stop()
	client := &http.Client{Timeout: 3 * time.Second}

	for range ticker.C {
		// If already promoted (won election), stop watching old master
		if node.IsMaster {
			return
		}

		resp, err := client.Get(masterAddr + "/health")
		if err != nil {
			consecutiveFails++
			log.Printf("[Slave %s] Master health fail %d/3: %v", node.ID, consecutiveFails, err)
		} else {
			if resp.StatusCode == 200 {
				consecutiveFails = 0
			} else {
				consecutiveFails++
				log.Printf("[Slave %s] Master unhealthy %d/3: HTTP %d", node.ID, consecutiveFails, resp.StatusCode)
			}
			resp.Body.Close()
		}

		if consecutiveFails >= 3 {
			log.Printf("⚡ [Slave %s] Master down — starting two-phase election", node.ID)
			// PromoteToMaster handles coordination — only winner actually promotes
			node.PromoteToMaster()
			// After election: if we won → IsMaster=true and we return
			// If we lost → IsMaster=false, wait for /election/result, DemoteToSlave handles re-watch
			return
		}
	}
}

func getEnv(key, fallback string) string {
	if v, ok := os.LookupEnv(key); ok && v != "" {
		return v
	}
	return fallback
}
