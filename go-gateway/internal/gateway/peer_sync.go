package gateway

import (
	"bytes"
	"encoding/json"
	"fmt"
	"log"
	"net/http"
	"time"

	"gateway/internal/partition"
	"gateway/internal/ratelimit"
)

type PeerSyncServer struct {
	nodeID  string
	gossip  *partition.GossipManager
	limiter *ratelimit.BidirectionalLimiter
	mux     *http.ServeMux
}

func NewPeerSyncServer(nodeID string, gossip *partition.GossipManager, limiter *ratelimit.BidirectionalLimiter) *PeerSyncServer {
	s := &PeerSyncServer{
		nodeID:  nodeID,
		gossip:  gossip,
		limiter: limiter,
		mux:     http.NewServeMux(),
	}

	s.mux.HandleFunc("/peer/gossip", s.handleGossip)
	s.mux.HandleFunc("/peer/sync_counters", s.handleSyncCounters)
	s.mux.HandleFunc("/peer/health", s.handlePeerHealth)

	return s
}

func (s *PeerSyncServer) Handler() http.Handler {
	return s.mux
}

func (s *PeerSyncServer) handleGossip(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}

	var req struct {
		SenderID string                 `json:"sender_id"`
		Nodes    []gossipNodeStateJSON  `json:"nodes"`
		Gen      uint64                 `json:"generation"`
	}

	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}

	remoteStates := make([]partition.NodeState, len(req.Nodes))
	for i, n := range req.Nodes {
		remoteStates[i] = partition.NodeState{
			ID:           n.NodeID,
			Status:       partition.NodeStatus(n.Status),
			HeartbeatSeq: n.HeartbeatSeq,
			LastSeen:     time.Now(),
			Generation:   n.Generation,
		}
	}

	s.gossip.MergeState(remoteStates)

	localStates := s.gossip.GetLocalState()
	respNodes := make([]gossipNodeStateJSON, len(localStates))
	for i, n := range localStates {
		respNodes[i] = gossipNodeStateJSON{
			NodeID:       n.ID,
			Status:       int(n.Status),
			HeartbeatSeq: n.HeartbeatSeq,
			Generation:   n.Generation,
		}
	}

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(map[string]interface{}{
		"success": true,
		"nodes":   respNodes,
	})
}

func (s *PeerSyncServer) handleSyncCounters(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}

	var peerSync ratelimit.CounterSync
	if err := json.NewDecoder(r.Body).Decode(&peerSync); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}

	s.limiter.MergePeerCounters(peerSync)

	localSync := s.limiter.GetSyncPayload()
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(localSync)
}

func (s *PeerSyncServer) handlePeerHealth(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(map[string]interface{}{
		"node_id":  s.nodeID,
		"alive":    true,
		"degraded": s.gossip.IsDegraded(),
	})
}

type gossipNodeStateJSON struct {
	NodeID       string `json:"node_id"`
	Status       int    `json:"status"`
	HeartbeatSeq uint64 `json:"heartbeat_seq"`
	Generation   uint64 `json:"generation"`
}

// PeerSyncClient sends gossip and counter syncs to peer gateway nodes
type PeerSyncClient struct {
	nodeID string
	peers  []string
	gossip *partition.GossipManager
	limiter *ratelimit.BidirectionalLimiter
	client  *http.Client
	stopCh  chan struct{}
}

func NewPeerSyncClient(nodeID string, peers []string, gossip *partition.GossipManager, limiter *ratelimit.BidirectionalLimiter) *PeerSyncClient {
	return &PeerSyncClient{
		nodeID:  nodeID,
		peers:   peers,
		gossip:  gossip,
		limiter: limiter,
		client:  &http.Client{Timeout: 3 * time.Second},
		stopCh:  make(chan struct{}),
	}
}

func (pc *PeerSyncClient) Start() {
	go pc.gossipLoop()
	go pc.counterSyncLoop()
}

func (pc *PeerSyncClient) Stop() {
	close(pc.stopCh)
}

func (pc *PeerSyncClient) gossipLoop() {
	ticker := time.NewTicker(1 * time.Second)
	defer ticker.Stop()

	for {
		select {
		case <-pc.stopCh:
			return
		case <-ticker.C:
			peer := pc.gossip.GetRandomPeer()
			if peer == "" {
				continue
			}
			pc.sendGossip(peer)
		}
	}
}

func (pc *PeerSyncClient) counterSyncLoop() {
	ticker := time.NewTicker(5 * time.Second)
	defer ticker.Stop()

	for {
		select {
		case <-pc.stopCh:
			return
		case <-ticker.C:
			for _, peer := range pc.peers {
				pc.sendCounterSync(peer)
			}
		}
	}
}

func (pc *PeerSyncClient) sendGossip(peer string) {
	localStates := pc.gossip.GetLocalState()
	nodes := make([]gossipNodeStateJSON, len(localStates))
	for i, n := range localStates {
		nodes[i] = gossipNodeStateJSON{
			NodeID:       n.ID,
			Status:       int(n.Status),
			HeartbeatSeq: n.HeartbeatSeq,
			Generation:   n.Generation,
		}
	}

	payload := map[string]interface{}{
		"sender_id":  pc.nodeID,
		"nodes":      nodes,
		"generation": pc.gossip.GetGeneration(),
	}

	body, _ := json.Marshal(payload)
	url := fmt.Sprintf("http://%s/peer/gossip", peer)
	resp, err := pc.client.Post(url, "application/json", bytes.NewReader(body))
	if err != nil {
		return
	}
	defer resp.Body.Close()

	if resp.StatusCode == http.StatusOK {
		var result struct {
			Nodes []gossipNodeStateJSON `json:"nodes"`
		}
		json.NewDecoder(resp.Body).Decode(&result)

		remoteStates := make([]partition.NodeState, len(result.Nodes))
		for i, n := range result.Nodes {
			remoteStates[i] = partition.NodeState{
				ID:           n.NodeID,
				Status:       partition.NodeStatus(n.Status),
				HeartbeatSeq: n.HeartbeatSeq,
				LastSeen:     time.Now(),
				Generation:   n.Generation,
			}
		}
		pc.gossip.MergeState(remoteStates)
		pc.gossip.RecordHeartbeat(peer, 0, 0)
	}
}

func (pc *PeerSyncClient) sendCounterSync(peer string) {
	localSync := pc.limiter.GetSyncPayload()
	body, _ := json.Marshal(localSync)

	url := fmt.Sprintf("http://%s/peer/sync_counters", peer)
	resp, err := pc.client.Post(url, "application/json", bytes.NewReader(body))
	if err != nil {
		return
	}
	defer resp.Body.Close()

	if resp.StatusCode == http.StatusOK {
		var peerSync ratelimit.CounterSync
		json.NewDecoder(resp.Body).Decode(&peerSync)
		pc.limiter.MergePeerCounters(peerSync)
	}
}
