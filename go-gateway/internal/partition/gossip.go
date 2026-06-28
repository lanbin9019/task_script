package partition

import (
	"log"
	"math/rand"
	"sync"
	"sync/atomic"
	"time"
)

type NodeStatus int

const (
	StatusAlive   NodeStatus = 0
	StatusSuspect NodeStatus = 1
	StatusDead    NodeStatus = 2
)

type NodeState struct {
	ID           string
	Status       NodeStatus
	HeartbeatSeq uint64
	LastSeen     time.Time
	Generation   uint64
}

type GossipCallback func(degraded bool)

type GossipManager struct {
	mu             sync.RWMutex
	selfID         string
	generation     uint64
	heartbeatSeq   uint64
	nodes          map[string]*NodeState
	peers          []string
	suspectTimeout time.Duration
	deadTimeout    time.Duration
	degraded       atomic.Bool
	callback       GossipCallback
	stopCh         chan struct{}
	wg             sync.WaitGroup
}

func NewGossipManager(selfID string, peers []string, callback GossipCallback) *GossipManager {
	nodes := make(map[string]*NodeState)
	for _, peer := range peers {
		nodes[peer] = &NodeState{
			ID:       peer,
			Status:   StatusAlive,
			LastSeen: time.Now(),
		}
	}

	return &GossipManager{
		selfID:         selfID,
		generation:     1,
		nodes:          nodes,
		peers:          peers,
		suspectTimeout: 5 * time.Second,
		deadTimeout:    15 * time.Second,
		callback:       callback,
		stopCh:         make(chan struct{}),
	}
}

func (g *GossipManager) Start() {
	g.wg.Add(1)
	go g.gossipLoop()
}

func (g *GossipManager) Stop() {
	close(g.stopCh)
	g.wg.Wait()
}

func (g *GossipManager) gossipLoop() {
	defer g.wg.Done()
	ticker := time.NewTicker(1 * time.Second)
	defer ticker.Stop()

	for {
		select {
		case <-g.stopCh:
			return
		case <-ticker.C:
			g.heartbeatSeq++
			g.checkTimeouts()
			g.detectPartition()
		}
	}
}

func (g *GossipManager) GetRandomPeer() string {
	g.mu.RLock()
	defer g.mu.RUnlock()
	if len(g.peers) == 0 {
		return ""
	}
	return g.peers[rand.Intn(len(g.peers))]
}

func (g *GossipManager) GetLocalState() []NodeState {
	g.mu.RLock()
	defer g.mu.RUnlock()

	states := make([]NodeState, 0, len(g.nodes)+1)
	states = append(states, NodeState{
		ID:           g.selfID,
		Status:       StatusAlive,
		HeartbeatSeq: g.heartbeatSeq,
		LastSeen:     time.Now(),
		Generation:   g.generation,
	})

	for _, node := range g.nodes {
		states = append(states, *node)
	}
	return states
}

func (g *GossipManager) MergeState(remote []NodeState) {
	g.mu.Lock()
	defer g.mu.Unlock()

	for _, rs := range remote {
		if rs.ID == g.selfID {
			continue
		}

		local, exists := g.nodes[rs.ID]
		if !exists {
			g.nodes[rs.ID] = &NodeState{
				ID:           rs.ID,
				Status:       rs.Status,
				HeartbeatSeq: rs.HeartbeatSeq,
				LastSeen:     time.Now(),
				Generation:   rs.Generation,
			}
			continue
		}

		if rs.HeartbeatSeq > local.HeartbeatSeq {
			local.HeartbeatSeq = rs.HeartbeatSeq
			local.LastSeen = time.Now()
			local.Generation = rs.Generation
			if local.Status != StatusAlive {
				local.Status = StatusAlive
				log.Printf("[gossip] node %s recovered", rs.ID)
			}
		}
	}
}

func (g *GossipManager) RecordHeartbeat(nodeID string, seq uint64, gen uint64) {
	g.mu.Lock()
	defer g.mu.Unlock()

	node, exists := g.nodes[nodeID]
	if !exists {
		g.nodes[nodeID] = &NodeState{
			ID:           nodeID,
			Status:       StatusAlive,
			HeartbeatSeq: seq,
			LastSeen:     time.Now(),
			Generation:   gen,
		}
		return
	}

	if seq > node.HeartbeatSeq {
		node.HeartbeatSeq = seq
		node.LastSeen = time.Now()
		node.Generation = gen
		node.Status = StatusAlive
	}
}

func (g *GossipManager) checkTimeouts() {
	g.mu.Lock()
	defer g.mu.Unlock()

	now := time.Now()
	for _, node := range g.nodes {
		elapsed := now.Sub(node.LastSeen)

		switch node.Status {
		case StatusAlive:
			if elapsed > g.suspectTimeout {
				node.Status = StatusSuspect
				log.Printf("[gossip] node %s is SUSPECT", node.ID)
			}
		case StatusSuspect:
			if elapsed > g.deadTimeout {
				node.Status = StatusDead
				log.Printf("[gossip] node %s is DEAD", node.ID)
			}
		}
	}
}

func (g *GossipManager) detectPartition() {
	g.mu.RLock()
	aliveCount := 0
	totalCount := len(g.nodes)
	for _, node := range g.nodes {
		if node.Status == StatusAlive {
			aliveCount++
		}
	}
	g.mu.RUnlock()

	majority := totalCount/2 + 1
	isPartitioned := aliveCount < majority

	wasDegraded := g.degraded.Load()
	if isPartitioned && !wasDegraded {
		g.degraded.Store(true)
		log.Printf("[gossip] PARTITION DETECTED - entering degraded mode (alive: %d/%d)", aliveCount, totalCount)
		if g.callback != nil {
			g.callback(true)
		}
	} else if !isPartitioned && wasDegraded {
		g.degraded.Store(false)
		log.Printf("[gossip] PARTITION HEALED - exiting degraded mode (alive: %d/%d)", aliveCount, totalCount)
		if g.callback != nil {
			g.callback(false)
		}
	}
}

func (g *GossipManager) IsDegraded() bool {
	return g.degraded.Load()
}

func (g *GossipManager) GetNodeStatus(nodeID string) NodeStatus {
	g.mu.RLock()
	defer g.mu.RUnlock()
	if node, exists := g.nodes[nodeID]; exists {
		return node.Status
	}
	return StatusDead
}

func (g *GossipManager) GetAliveNodes() []string {
	g.mu.RLock()
	defer g.mu.RUnlock()
	var alive []string
	for _, node := range g.nodes {
		if node.Status == StatusAlive {
			alive = append(alive, node.ID)
		}
	}
	return alive
}

func (g *GossipManager) GetGeneration() uint64 {
	return g.generation
}

func (g *GossipManager) IncrementGeneration() {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.generation++
}
