// cmd/master/main.go
//
// IMPORTANT BEHAVIOR:
//   On first start  → IsMaster=true  (original master)
//   On re-start after being demoted → contacts current master, demotes self to slave
//
// How we know if we were demoted?
//   We check GET /health on the known slaves (from --peers flag or discovery).
//   If any slave replies with is_master=true → we are the old master → become slave.
//   If nobody is master and we start fresh → we are master.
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

	"strings"

	"distributed-db/internal/logger"
	"distributed-db/internal/server"
	"distributed-db/internal/storage"
)

func main() {
	id      := flag.String("id",    getEnv("NODE_ID",  "master-1"),     "unique node ID")
	port    := flag.String("port",  getEnv("PORT",     "9090"),          "HTTP listen port")
	dataDir := flag.String("data",  getEnv("DATA_DIR", "./data/master"), "storage directory")
	webDir  := flag.String("web",   getEnv("WEB_DIR",  "./web"),         "web UI directory")
	logsDir := flag.String("logs",  getEnv("LOGS_DIR", "./logs"),        "logs directory")
	// Optional: known slave addresses to check if a new master was elected
	// e.g. --peers http://localhost:8081,http://localhost:8082,http://localhost:8083
	peers   := flag.String("peers", getEnv("PEERS", ""), "comma-separated slave addresses for re-join check")
	flag.Parse()

	address := "http://localhost:" + *port

	engine, err := storage.NewEngine(*dataDir, *id)
	if err != nil { log.Fatalf("storage: %v", err) }

	lg, err := logger.New(*logsDir, *id)
	if err != nil { log.Fatalf("logger: %v", err) }
	defer lg.Close()

	// ── Check if a new master was elected while we were down ─────────────────
	// If yes → start as slave under new master, not as master
	newMasterAddr := findCurrentMaster(*peers, address)

	var node *server.Node
	if newMasterAddr != "" {
		// We were gone and someone else became master — start as slave
		log.Printf("╔══════════════════════════════════════╗")
		log.Printf("║  ⬇ STARTING AS SLAVE (was demoted)   ║")
		log.Printf("║  New master: %-24s ║", newMasterAddr)
		log.Printf("╚══════════════════════════════════════╝")
		node = server.NewNode(*id, address, false, engine, newMasterAddr, lg)
	} else {
		// No other master found — start as original master
		log.Printf("╔══════════════════════════════════════╗")
		log.Printf("║   DISTRIBUTED-DB  ·  MASTER NODE      ║")
		log.Printf("║  ID: %-32s ║", *id)
		log.Printf("╚══════════════════════════════════════╝")
		node = server.NewNode(*id, address, true, engine, "", lg)
	}

	mux := http.NewServeMux()
	node.RegisterRoutes(mux)
	server.RegisterImportRoutes(mux, node)

	// ── Serve correct UI based on role ───────────────────────────────────────
	mux.HandleFunc("/static/", func(w http.ResponseWriter, r *http.Request) {
		http.StripPrefix("/static/", http.FileServer(http.Dir(filepath.Join(*webDir, "static")))).ServeHTTP(w, r)
	})
	mux.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/" && r.URL.Path != "/index.html" {
			http.NotFound(w, r)
			return
		}
		// Serve UI based on CURRENT role (dynamic — role can change after demotion)
		if node.IsMaster {
			http.ServeFile(w, r, filepath.Join(*webDir, "templates", "index.html"))
		} else {
			http.ServeFile(w, r, filepath.Join(*webDir, "slave-templates", "slave.html"))
		}
	})

	// If we started as slave, register with new master
	if newMasterAddr != "" {
		go registerAsSlave(*id, address, newMasterAddr)
		go watchMasterLoop(node, newMasterAddr)
	}

	log.Printf("[Node %s] Listening on :%s  isMaster=%v", *id, *port, node.IsMaster)
	if err := http.ListenAndServe(":"+*port, mux); err != nil {
		log.Fatalf("server: %v", err)
	}
}

// findCurrentMaster checks known peers to see if any of them is now master.
// Returns the address of the current master, or "" if none found.
func findCurrentMaster(peersCSV, myAddress string) string {
	if peersCSV == "" {
		return ""
	}
	// Parse comma-separated peers
	var peerList []string
	for _, p := range splitCSV(peersCSV) {
		p = strings.TrimSpace(p)
		if p != "" && p != myAddress {
			peerList = append(peerList, p)
		}
	}
	if len(peerList) == 0 {
		return ""
	}

	client := &http.Client{Timeout: 3 * time.Second}
	for _, peer := range peerList {
		resp, err := client.Get(peer + "/info")
		if err != nil {
			continue
		}
		var info struct {
			IsMaster bool   `json:"is_master"`
			Address  string `json:"address"`
		}
		if decErr := json.NewDecoder(resp.Body).Decode(&info); decErr == nil && info.IsMaster {
			resp.Body.Close()
			log.Printf("Found active master at %s", peer)
			return peer
		}
		resp.Body.Close()
	}
	return ""
}

func registerAsSlave(id, ownAddress, masterAddr string) {
	body, _ := json.Marshal(map[string]string{"id": id, "address": ownAddress})
	client := &http.Client{Timeout: 5 * time.Second}
	for attempt := 1; attempt <= 10; attempt++ {
		resp, err := client.Post(masterAddr+"/register", "application/json", bytes.NewReader(body))
		if err == nil && resp != nil {
			resp.Body.Close()
			if resp.StatusCode == 200 {
				log.Printf("[%s] Re-registered with new master ✓", id)
				return
			}
		}
		time.Sleep(time.Duration(attempt) * 2 * time.Second)
	}
	log.Printf("[%s] Could not re-register with master", id)
}

func watchMasterLoop(node *server.Node, masterAddr string) {
	consecutiveFails := 0
	ticker := time.NewTicker(5 * time.Second)
	defer ticker.Stop()
	client := &http.Client{Timeout: 3 * time.Second}
	for range ticker.C {
		if node.IsMaster { return }
		resp, err := client.Get(masterAddr + "/health")
		if err != nil {
			consecutiveFails++
		} else {
			if resp.StatusCode == 200 { consecutiveFails = 0 } else { consecutiveFails++ }
			resp.Body.Close()
		}
		if consecutiveFails >= 3 {
			node.MasterAddr = masterAddr
			go node.PromoteToMaster()
			return
		}
	}
}

func splitCSV(s string) []string {
	var out []string
	start := 0
	for i := 0; i < len(s); i++ {
		if s[i] == ',' {
			out = append(out, s[start:i])
			start = i + 1
		}
	}
	out = append(out, s[start:])
	return out
}

func getEnv(key, fallback string) string {
	if v, ok := os.LookupEnv(key); ok && v != "" { return v }
	return fallback
}
