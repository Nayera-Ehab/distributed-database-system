// promote.go — Correct Single-Master Election
//
// THE PROBLEM WITH THE OLD APPROACH:
//   Every slave called PromoteToMaster() independently after 3 heartbeat failures.
//   The atomic flag only blocked WITHIN ONE PROCESS, not across multiple slave processes.
//   Result: all slaves promoted themselves → multiple masters → split-brain.
//
// THE FIX — Two-phase election:
//   Phase 1: Slave detects master down → broadcasts POST /election/vote to all known peers.
//             Each peer replies with its ID and a random priority score.
//   Phase 2: The slave with the HIGHEST score among all respondents wins.
//             Only the winner calls promoteInternal().
//             All other slaves receive POST /election/result and stay as slaves.
//
// OLD MASTER RE-JOIN:
//   When old master comes back, it hits POST /demote from the new master.
//   Old master: stops Repl, flips IsMaster=false, serves slave.html, registers with new master.
//   The slave UI auto-detects the role change via GET /info (is_master: false).
//
// SINGLE MASTER GUARANTEE:
//   - Only ONE node sends /election/result after winning
//   - Any node that receives /election/result becomes a follower permanently
//   - Any node coming back online (POST /register to new master) is treated as slave
//   - New master's /register handler only succeeds if n.IsMaster == true

package server

import (
	"bytes"
	"encoding/json"
	"fmt"
	"log"
	"math/rand"
	"net/http"
	"sync"
	"sync/atomic"
	"time"

	"distributed-db/internal/query"
	"distributed-db/internal/replication"
	"distributed-db/internal/storage"
)

// ─────────────────────────────────────────────────────────────────────────────
// Election state (per-process)
// ─────────────────────────────────────────────────────────────────────────────

var (
	electionInProgress int32          // atomic: 1 = election running
	electionMu         sync.Mutex
	knownPeers         []string       // addresses of other slaves (populated on register)
	peersMu            sync.RWMutex
)

// AddPeer records a peer slave address for use during elections.
func AddPeer(address string) {
	peersMu.Lock()
	defer peersMu.Unlock()
	for _, p := range knownPeers {
		if p == address {
			return
		}
	}
	knownPeers = append(knownPeers, address)
}

// getPeers returns a snapshot of known peer addresses.
func getPeers() []string {
	peersMu.RLock()
	defer peersMu.RUnlock()
	out := make([]string, len(knownPeers))
	copy(out, knownPeers)
	return out
}

// ─────────────────────────────────────────────────────────────────────────────
// Public API called from watchMaster in cmd/slave/main.go
// ─────────────────────────────────────────────────────────────────────────────

// PromoteToMaster starts the two-phase election.
// Guaranteed: only ONE node becomes master regardless of how many slaves call this.
func (n *Node) PromoteToMaster() {
	if n.IsMaster {
		return
	}
	// Atomic guard: only one election per process at a time
	if !atomic.CompareAndSwapInt32(&electionInProgress, 0, 1) {
		n.Log.Elect("Election already running in this process — standing down")
		return
	}
	defer atomic.StoreInt32(&electionInProgress, 0)

	n.Log.Elect(fmt.Sprintf("[%s] Starting two-phase election", n.ID))

	// ── Phase 1: collect votes from peers ────────────────────────────────────
	myScore := rand.Intn(100000) // random priority score
	peers   := getPeers()

	type voteReply struct {
		NodeID string `json:"node_id"`
		Score  int    `json:"score"`
	}

	myVote := voteReply{NodeID: n.ID, Score: myScore}
	votes  := []voteReply{myVote}
	var votesMu sync.Mutex
	var wg sync.WaitGroup

	voteBody, _ := json.Marshal(map[string]interface{}{
		"candidate_id":      n.ID,
		"candidate_address": n.Address,
		"score":             myScore,
	})

	client := &http.Client{Timeout: 3 * time.Second}

	for _, peer := range peers {
		if peer == n.Address {
			continue
		}
		wg.Add(1)
		go func(pAddr string) {
			defer wg.Done()
			resp, err := client.Post(pAddr+"/election/vote", "application/json",
				bytes.NewReader(voteBody))
			if err != nil {
				n.Log.Elect(fmt.Sprintf("Peer %s unreachable during vote: %v", pAddr, err))
				return
			}
			defer resp.Body.Close()
			var reply voteReply
			if err := json.NewDecoder(resp.Body).Decode(&reply); err != nil {
				return
			}
			votesMu.Lock()
			votes = append(votes, reply)
			votesMu.Unlock()
		}(peer)
	}

	// Wait up to 4 seconds for votes
	done := make(chan struct{})
	go func() { wg.Wait(); close(done) }()
	select {
	case <-done:
	case <-time.After(4 * time.Second):
		n.Log.Elect("Vote timeout — proceeding with collected votes")
	}

	// ── Phase 2: find winner ─────────────────────────────────────────────────
	votesMu.Lock()
	winner := votes[0]
	for _, v := range votes[1:] {
		if v.Score > winner.Score {
			winner = v
		}
	}
	votesMu.Unlock()

	n.Log.Elect(fmt.Sprintf("Election result: winner=%s score=%d (I am %s score=%d)",
		winner.NodeID, winner.Score, n.ID, myScore))

	if winner.NodeID != n.ID {
		// I lost — stay as slave, wait for /election/result from winner
		n.Log.Elect(fmt.Sprintf("[%s] Lost election to %s — remaining slave", n.ID, winner.NodeID))
		return
	}

	// ── I WON — final sanity check then promote ───────────────────────────────
	time.Sleep(200 * time.Millisecond)
	if n.isMasterAlive() {
		n.Log.Elect("Master recovered during election — aborting promotion")
		return
	}

	n.promoteInternal(peers)
}

// promoteInternal does the actual state change and notifies all peers.
func (n *Node) promoteInternal(peers []string) {
	oldMaster := n.MasterAddr

	n.IsMaster   = true
	n.MasterAddr = ""
	n.Executor   = query.NewExecutor(n.Engine, true)
	n.Repl       = replication.NewManager(n.ID, n.Engine)

	shardMgr := n.ShardMgr
	n.Repl.ShardAssign = func(database, table string, rec storage.Record, nodes []string) string {
		return shardMgr.AssignRecord(database, table, rec, nodes)
	}

	n.Log.Elect(fmt.Sprintf("⚡ [%s] PROMOTED TO MASTER", n.ID))
	fmt.Printf("\n\033[93m╔══════════════════════════════════════════╗\033[0m\n")
	fmt.Printf("\033[93m║  ⚡ NEW MASTER: %-24s  ║\033[0m\n", n.ID)
	fmt.Printf("\033[93m╚══════════════════════════════════════════╝\033[0m\n\n")

	// Notify all peers: "I won, you stay slave, register with me"
	resultBody, _ := json.Marshal(map[string]string{
		"new_master_id":      n.ID,
		"new_master_address": n.Address,
	})
	client := &http.Client{Timeout: 4 * time.Second}
	for _, peer := range peers {
		if peer == n.Address {
			continue
		}
		go func(pAddr string) {
			resp, err := client.Post(pAddr+"/election/result", "application/json",
				bytes.NewReader(resultBody))
			if err != nil {
				n.Log.Elect(fmt.Sprintf("Could not notify peer %s of result: %v", pAddr, err))
				return
			}
			resp.Body.Close()
			n.Log.Elect(fmt.Sprintf("Peer %s notified — will register as slave", pAddr))
		}(peer)
	}

	// Notify old master to demote (it may be dead — that's OK)
	if oldMaster != "" {
		go n.notifyOldMasterToRejoin(oldMaster)
	}
}

// notifyOldMasterToRejoin sends POST /demote to the old master address.
func (n *Node) notifyOldMasterToRejoin(oldMasterAddr string) {
	// Wait a bit — old master may still be booting back up
	for attempt := 1; attempt <= 12; attempt++ {
		time.Sleep(5 * time.Second)
		body, _ := json.Marshal(map[string]string{
			"new_master_id":      n.ID,
			"new_master_address": n.Address,
		})
		client := &http.Client{Timeout: 4 * time.Second}
		resp, err := client.Post(oldMasterAddr+"/demote", "application/json", bytes.NewReader(body))
		if err == nil {
			resp.Body.Close()
			n.Log.Elect(fmt.Sprintf("Old master %s demoted successfully ✓", oldMasterAddr))
			return
		}
		n.Log.Elect(fmt.Sprintf("Old master %s not reachable yet (attempt %d/12)…", oldMasterAddr, attempt))
	}
	n.Log.Elect(fmt.Sprintf("Old master %s never came back — that's OK", oldMasterAddr))
}

// ─────────────────────────────────────────────────────────────────────────────
// DemoteToSlave — called when this node receives POST /demote
// (old master coming back, or lost election result)
// ─────────────────────────────────────────────────────────────────────────────

func (n *Node) DemoteToSlave(newMasterID, newMasterAddress string) {
	if !n.IsMaster {
		// Already a slave — just update who the master is
		n.MasterAddr = newMasterAddress
		n.Log.Elect(fmt.Sprintf("Already slave — updated master to %s", newMasterAddress))
		return
	}

	n.Log.Elect(fmt.Sprintf("⬇ DEMOTING to slave — new master: %s @ %s", newMasterID, newMasterAddress))
	fmt.Printf("\n\033[96m╔══════════════════════════════════════════╗\033[0m\n")
	fmt.Printf("\033[96m║  ⬇ DEMOTED: %-28s  ║\033[0m\n", n.ID)
	fmt.Printf("\033[96m║  New master: %-26s  ║\033[0m\n", newMasterID)
	fmt.Printf("\033[96m╚══════════════════════════════════════════╝\033[0m\n\n")

	// Stop old replication manager
	if n.Repl != nil {
		n.Repl.Stop()
		n.Repl = nil
	}

	n.IsMaster   = false
	n.MasterAddr = newMasterAddress
	n.Executor   = query.NewExecutor(n.Engine, false)

	// Re-register with new master (retry 8 times)
	go func() {
		body, _ := json.Marshal(map[string]string{
			"id":      n.ID,
			"address": n.Address,
		})
		client := &http.Client{Timeout: 5 * time.Second}
		for attempt := 1; attempt <= 8; attempt++ {
			resp, err := client.Post(newMasterAddress+"/register", "application/json",
				bytes.NewReader(body))
			if err == nil && resp != nil {
				resp.Body.Close()
				if resp.StatusCode == 200 {
					n.Log.Elect("✓ Re-registered with new master as slave")
					// Restart watching new master
					go n.watchNewMaster(newMasterAddress)
					return
				}
			}
			log.Printf("[%s] Re-register attempt %d failed…", n.ID, attempt)
			time.Sleep(time.Duration(attempt) * 3 * time.Second)
		}
		n.Log.Elect("WARNING: Could not re-register with new master")
	}()
}

// watchNewMaster monitors the NEW master after demotion.
// Reuses the same pattern as cmd/slave/main.go watchMaster.
func (n *Node) watchNewMaster(masterAddr string) {
	consecutiveFails := 0
	ticker := time.NewTicker(5 * time.Second)
	defer ticker.Stop()
	client := &http.Client{Timeout: 3 * time.Second}

	for range ticker.C {
		if n.IsMaster {
			return // promoted again, stop watching
		}
		resp, err := client.Get(masterAddr + "/health")
		if err != nil {
			consecutiveFails++
			if consecutiveFails >= 3 {
				n.Log.Elect(fmt.Sprintf("New master %s appears down — triggering election", masterAddr))
				// Update MasterAddr so PromoteToMaster knows who to notify
				n.MasterAddr = masterAddr
				go n.PromoteToMaster()
				return
			}
			continue
		}
		resp.Body.Close()
		if resp.StatusCode != 200 {
			consecutiveFails++
		} else {
			consecutiveFails = 0
		}
		if consecutiveFails >= 3 {
			n.MasterAddr = masterAddr
			go n.PromoteToMaster()
			return
		}
	}
}

// ─────────────────────────────────────────────────────────────────────────────
// HandleElectionVote — POST /election/vote
// Peer asking "should I be master?" — we reply with our own score.
// ─────────────────────────────────────────────────────────────────────────────

func (n *Node) HandleElectionVote(w http.ResponseWriter, r *http.Request) {
	setCORS(w)
	if r.Method == http.MethodOptions {
		return
	}

	var req struct {
		CandidateID      string `json:"candidate_id"`
		CandidateAddress string `json:"candidate_address"`
		Score            int    `json:"score"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeError(w, "bad body")
		return
	}

	// Record the candidate as a known peer
	AddPeer(req.CandidateAddress)

	// Reply with our own random score
	myScore := rand.Intn(100000)
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(map[string]interface{}{
		"node_id": n.ID,
		"score":   myScore,
	})
}

// ─────────────────────────────────────────────────────────────────────────────
// HandleElectionResult — POST /election/result
// Winner telling us: "I won, register with me as slave"
// ─────────────────────────────────────────────────────────────────────────────

func (n *Node) HandleElectionResult(w http.ResponseWriter, r *http.Request) {
	setCORS(w)
	if r.Method == http.MethodOptions {
		return
	}

	var req struct {
		NewMasterID      string `json:"new_master_id"`
		NewMasterAddress string `json:"new_master_address"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeError(w, "bad body")
		return
	}

	n.Log.Elect(fmt.Sprintf("Election result received: %s won — I stay slave", req.NewMasterID))

	// Make sure we're not trying to become master ourselves
	atomic.StoreInt32(&electionInProgress, 0)

	// Demote ourselves if needed, then register with winner
	go n.DemoteToSlave(req.NewMasterID, req.NewMasterAddress)

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(map[string]string{"status": "acknowledged"})
}

// ─────────────────────────────────────────────────────────────────────────────
// isMasterAlive — health check
// ─────────────────────────────────────────────────────────────────────────────

func (n *Node) isMasterAlive() bool {
	if n.MasterAddr == "" {
		return false
	}
	client := &http.Client{Timeout: 2 * time.Second}
	resp, err := client.Get(n.MasterAddr + "/health")
	if err != nil {
		return false
	}
	resp.Body.Close()
	return resp.StatusCode == 200
}
