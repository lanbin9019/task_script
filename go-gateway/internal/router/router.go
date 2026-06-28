package router

import (
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"sync"
	"time"
)

type PathDirection int

const (
	DirInbound  PathDirection = 0
	DirOutbound PathDirection = 1
)

type PathEntry struct {
	RequestID     string
	TransactionID string
	Path          []string
	Direction     PathDirection
	CreatedAt     time.Time
	LastUsed      time.Time
}

type SymmetricRouter struct {
	mu              sync.RWMutex
	affinityTable   map[string]*PathEntry
	serviceMap      map[string][]string
	defaultBackends []string
	ttl             time.Duration
	stopCh          chan struct{}
	wg              sync.WaitGroup
}

func NewSymmetricRouter(ttl time.Duration) *SymmetricRouter {
	r := &SymmetricRouter{
		affinityTable:   make(map[string]*PathEntry),
		serviceMap:      make(map[string][]string),
		defaultBackends: nil,
		ttl:             ttl,
		stopCh:          make(chan struct{}),
	}
	r.wg.Add(1)
	go r.cleanupLoop()
	return r
}

func (r *SymmetricRouter) SetDefaultBackends(backends []string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.defaultBackends = backends
}

func (r *SymmetricRouter) RegisterService(service string, backends []string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.serviceMap[service] = backends
}

func (r *SymmetricRouter) GetRegisteredServices() map[string][]string {
	r.mu.RLock()
	defer r.mu.RUnlock()
	result := make(map[string][]string, len(r.serviceMap)+1)
	for k, v := range r.serviceMap {
		result[k] = v
	}
	if len(r.defaultBackends) > 0 {
		result["_default"] = r.defaultBackends
	}
	return result
}

func (r *SymmetricRouter) RemoveBackend(service, backend string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	backends := r.serviceMap[service]
	for i, b := range backends {
		if b == backend {
			r.serviceMap[service] = append(backends[:i], backends[i+1:]...)
			break
		}
	}
}

func (r *SymmetricRouter) RouteRequest(service, txnID string) (*PathEntry, string, error) {
	r.mu.Lock()
	defer r.mu.Unlock()

	backends := r.serviceMap[service]
	if len(backends) == 0 {
		backends = r.defaultBackends
	}
	if len(backends) == 0 {
		return nil, "", fmt.Errorf("no backends for service: %s", service)
	}

	requestID := generateRequestID()

	// Round-robin based on affinity table size for simplicity
	idx := len(r.affinityTable) % len(backends)
	target := backends[idx]

	entry := &PathEntry{
		RequestID:     requestID,
		TransactionID: txnID,
		Path:          []string{target},
		Direction:     DirInbound,
		CreatedAt:     time.Now(),
		LastUsed:      time.Now(),
	}
	r.affinityTable[requestID] = entry

	return entry, target, nil
}

func (r *SymmetricRouter) RouteResponse(requestID string) (*PathEntry, error) {
	r.mu.Lock()
	defer r.mu.Unlock()

	entry, exists := r.affinityTable[requestID]
	if !exists {
		return nil, fmt.Errorf("no path entry for request: %s", requestID)
	}

	entry.Direction = DirOutbound
	entry.LastUsed = time.Now()

	return entry, nil
}

func (r *SymmetricRouter) GetReversePath(requestID string) ([]string, error) {
	r.mu.RLock()
	defer r.mu.RUnlock()

	entry, exists := r.affinityTable[requestID]
	if !exists {
		return nil, fmt.Errorf("no path entry for request: %s", requestID)
	}

	reversed := make([]string, len(entry.Path))
	for i, hop := range entry.Path {
		reversed[len(entry.Path)-1-i] = hop
	}
	return reversed, nil
}

func (r *SymmetricRouter) AppendHop(requestID, hop string) error {
	r.mu.Lock()
	defer r.mu.Unlock()

	entry, exists := r.affinityTable[requestID]
	if !exists {
		return fmt.Errorf("no path entry for request: %s", requestID)
	}

	entry.Path = append(entry.Path, hop)
	entry.LastUsed = time.Now()
	return nil
}

func (r *SymmetricRouter) CompletePath(requestID string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	delete(r.affinityTable, requestID)
}

func (r *SymmetricRouter) InvalidatePathsThrough(nodeID string) int {
	r.mu.Lock()
	defer r.mu.Unlock()

	invalidated := 0
	for reqID, entry := range r.affinityTable {
		for _, hop := range entry.Path {
			if hop == nodeID {
				delete(r.affinityTable, reqID)
				invalidated++
				break
			}
		}
	}
	return invalidated
}

func (r *SymmetricRouter) Stop() {
	close(r.stopCh)
	r.wg.Wait()
}

func (r *SymmetricRouter) cleanupLoop() {
	defer r.wg.Done()
	ticker := time.NewTicker(10 * time.Second)
	defer ticker.Stop()

	for {
		select {
		case <-r.stopCh:
			return
		case <-ticker.C:
			r.cleanup()
		}
	}
}

func (r *SymmetricRouter) cleanup() {
	r.mu.Lock()
	defer r.mu.Unlock()

	now := time.Now()
	for reqID, entry := range r.affinityTable {
		if now.Sub(entry.LastUsed) > r.ttl {
			delete(r.affinityTable, reqID)
		}
	}
}

func generateRequestID() string {
	b := make([]byte, 16)
	rand.Read(b)
	return hex.EncodeToString(b)
}
