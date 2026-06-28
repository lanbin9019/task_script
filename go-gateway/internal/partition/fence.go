package partition

import (
	"fmt"
	"sync"
)

type FenceManager struct {
	mu        sync.RWMutex
	localGen  uint64
	tokens    map[string]uint64
}

func NewFenceManager() *FenceManager {
	return &FenceManager{
		localGen: 1,
		tokens:   make(map[string]uint64),
	}
}

func (f *FenceManager) ValidateFenceToken(resource string, token uint64) error {
	f.mu.RLock()
	defer f.mu.RUnlock()

	stored, exists := f.tokens[resource]
	if !exists {
		return nil
	}
	if token < stored {
		return fmt.Errorf("stale fence token: got %d, current is %d", token, stored)
	}
	return nil
}

func (f *FenceManager) UpdateFenceToken(resource string, token uint64) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if token > f.tokens[resource] {
		f.tokens[resource] = token
	}
}

func (f *FenceManager) InvalidateResource(resource string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	delete(f.tokens, resource)
}

func (f *FenceManager) RefreshGeneration() uint64 {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.localGen++
	return f.localGen
}

func (f *FenceManager) GetGeneration() uint64 {
	f.mu.RLock()
	defer f.mu.RUnlock()
	return f.localGen
}

func (f *FenceManager) InvalidateAll() {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.tokens = make(map[string]uint64)
	f.localGen++
}
