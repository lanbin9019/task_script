package ratelimit

import "sync"

type GCounter struct {
	mu     sync.RWMutex
	counts map[string]int64
}

func NewGCounter() *GCounter {
	return &GCounter{counts: make(map[string]int64)}
}

func (g *GCounter) Increment(nodeID string, delta int64) {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.counts[nodeID] += delta
}

func (g *GCounter) Value() int64 {
	g.mu.RLock()
	defer g.mu.RUnlock()
	var total int64
	for _, v := range g.counts {
		total += v
	}
	return total
}

func (g *GCounter) Merge(other *GCounter) {
	g.mu.Lock()
	defer g.mu.Unlock()
	other.mu.RLock()
	defer other.mu.RUnlock()

	for k, v := range other.counts {
		if v > g.counts[k] {
			g.counts[k] = v
		}
	}
}

func (g *GCounter) GetCounts() map[string]int64 {
	g.mu.RLock()
	defer g.mu.RUnlock()
	result := make(map[string]int64, len(g.counts))
	for k, v := range g.counts {
		result[k] = v
	}
	return result
}

func (g *GCounter) SetCounts(counts map[string]int64) {
	g.mu.Lock()
	defer g.mu.Unlock()
	for k, v := range counts {
		if v > g.counts[k] {
			g.counts[k] = v
		}
	}
}

type PNCounter struct {
	positive *GCounter
	negative *GCounter
}

func NewPNCounter() *PNCounter {
	return &PNCounter{
		positive: NewGCounter(),
		negative: NewGCounter(),
	}
}

func (p *PNCounter) Increment(nodeID string, delta int64) {
	p.positive.Increment(nodeID, delta)
}

func (p *PNCounter) Decrement(nodeID string, delta int64) {
	p.negative.Increment(nodeID, delta)
}

func (p *PNCounter) Value() int64 {
	return p.positive.Value() - p.negative.Value()
}

func (p *PNCounter) Merge(other *PNCounter) {
	p.positive.Merge(other.positive)
	p.negative.Merge(other.negative)
}
