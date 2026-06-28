package ratelimit

import (
	"sync"
	"time"
)

type Direction int

const (
	Inbound  Direction = 0
	Outbound Direction = 1
)

type TokenBucket struct {
	mu         sync.Mutex
	tokens     float64
	capacity   float64
	refillRate float64
	lastRefill time.Time
}

func NewTokenBucket(capacity float64, refillRate float64) *TokenBucket {
	return &TokenBucket{
		tokens:     capacity,
		capacity:   capacity,
		refillRate: refillRate,
		lastRefill: time.Now(),
	}
}

func (tb *TokenBucket) Allow() bool {
	tb.mu.Lock()
	defer tb.mu.Unlock()

	tb.refill()
	if tb.tokens >= 1 {
		tb.tokens--
		return true
	}
	return false
}

func (tb *TokenBucket) refill() {
	now := time.Now()
	elapsed := now.Sub(tb.lastRefill).Seconds()
	tb.tokens += elapsed * tb.refillRate
	if tb.tokens > tb.capacity {
		tb.tokens = tb.capacity
	}
	tb.lastRefill = now
}

type BidirectionalLimiter struct {
	mu           sync.RWMutex
	nodeID       string
	inbound      map[string]*TokenBucket
	outbound     map[string]*TokenBucket
	inConsumed   map[string]*GCounter
	outConsumed  map[string]*GCounter
	degraded     bool
	localQuota   float64
	defaultCap   float64
	defaultRate  float64
	vectorClock  uint64
}

func NewBidirectionalLimiter(nodeID string, capacity, rate float64) *BidirectionalLimiter {
	return &BidirectionalLimiter{
		nodeID:      nodeID,
		inbound:     make(map[string]*TokenBucket),
		outbound:    make(map[string]*TokenBucket),
		inConsumed:  make(map[string]*GCounter),
		outConsumed: make(map[string]*GCounter),
		localQuota:  capacity * 0.3,
		defaultCap:  capacity,
		defaultRate: rate,
	}
}

func (bl *BidirectionalLimiter) Allow(resource string, dir Direction) bool {
	bl.mu.Lock()
	defer bl.mu.Unlock()

	var bucket *TokenBucket
	var buckets map[string]*TokenBucket
	var counters map[string]*GCounter

	if dir == Inbound {
		buckets = bl.inbound
		counters = bl.inConsumed
	} else {
		buckets = bl.outbound
		counters = bl.outConsumed
	}

	bucket = buckets[resource]
	if bucket == nil {
		cap := bl.defaultCap
		rate := bl.defaultRate
		if bl.degraded {
			cap = bl.localQuota
			rate = bl.defaultRate * 0.3
		}
		bucket = NewTokenBucket(cap, rate)
		buckets[resource] = bucket
	}

	if bucket.Allow() {
		counter := counters[resource]
		if counter == nil {
			counter = NewGCounter()
			counters[resource] = counter
		}
		counter.Increment(bl.nodeID, 1)
		bl.vectorClock++
		return true
	}
	return false
}

func (bl *BidirectionalLimiter) EnterDegradedMode() {
	bl.mu.Lock()
	defer bl.mu.Unlock()

	bl.degraded = true
	for _, bucket := range bl.inbound {
		bucket.mu.Lock()
		bucket.capacity = bl.localQuota
		bucket.refillRate = bl.defaultRate * 0.3
		bucket.mu.Unlock()
	}
	for _, bucket := range bl.outbound {
		bucket.mu.Lock()
		bucket.capacity = bl.localQuota
		bucket.refillRate = bl.defaultRate * 0.3
		bucket.mu.Unlock()
	}
}

func (bl *BidirectionalLimiter) ExitDegradedMode() {
	bl.mu.Lock()
	defer bl.mu.Unlock()

	bl.degraded = false
	for _, bucket := range bl.inbound {
		bucket.mu.Lock()
		bucket.capacity = bl.defaultCap
		bucket.refillRate = bl.defaultRate
		bucket.mu.Unlock()
	}
	for _, bucket := range bl.outbound {
		bucket.mu.Lock()
		bucket.capacity = bl.defaultCap
		bucket.refillRate = bl.defaultRate
		bucket.mu.Unlock()
	}
}

type CounterSync struct {
	NodeID      string
	InCounters  map[string]map[string]int64
	OutCounters map[string]map[string]int64
	VectorClock uint64
}

func (bl *BidirectionalLimiter) GetSyncPayload() CounterSync {
	bl.mu.RLock()
	defer bl.mu.RUnlock()

	sync := CounterSync{
		NodeID:      bl.nodeID,
		InCounters:  make(map[string]map[string]int64),
		OutCounters: make(map[string]map[string]int64),
		VectorClock: bl.vectorClock,
	}

	for resource, counter := range bl.inConsumed {
		sync.InCounters[resource] = counter.GetCounts()
	}
	for resource, counter := range bl.outConsumed {
		sync.OutCounters[resource] = counter.GetCounts()
	}

	return sync
}

func (bl *BidirectionalLimiter) MergePeerCounters(peer CounterSync) {
	bl.mu.Lock()
	defer bl.mu.Unlock()

	for resource, counts := range peer.InCounters {
		counter := bl.inConsumed[resource]
		if counter == nil {
			counter = NewGCounter()
			bl.inConsumed[resource] = counter
		}
		counter.SetCounts(counts)
	}

	for resource, counts := range peer.OutCounters {
		counter := bl.outConsumed[resource]
		if counter == nil {
			counter = NewGCounter()
			bl.outConsumed[resource] = counter
		}
		counter.SetCounts(counts)
	}

	if peer.VectorClock > bl.vectorClock {
		bl.vectorClock = peer.VectorClock
	}
}

func (bl *BidirectionalLimiter) IsDegraded() bool {
	bl.mu.RLock()
	defer bl.mu.RUnlock()
	return bl.degraded
}
