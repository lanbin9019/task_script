package router

import (
	"testing"
	"time"
)

func TestRouteRequestWithRegisteredService(t *testing.T) {
	r := NewSymmetricRouter(60 * time.Second)
	defer r.Stop()

	r.RegisterService("backend-a", []string{"backend-a:8080"})

	entry, target, err := r.RouteRequest("backend-a", "txn-1")
	if err != nil {
		t.Fatalf("RouteRequest failed: %v", err)
	}
	if target != "backend-a:8080" {
		t.Fatalf("expected target backend-a:8080, got %s", target)
	}
	if entry.TransactionID != "txn-1" {
		t.Fatalf("expected txn ID txn-1, got %s", entry.TransactionID)
	}
}

func TestRouteRequestFallsBackToDefault(t *testing.T) {
	r := NewSymmetricRouter(60 * time.Second)
	defer r.Stop()

	r.SetDefaultBackends([]string{"default-a:8080", "default-b:8080"})

	entry, target, err := r.RouteRequest("unknown-service", "txn-2")
	if err != nil {
		t.Fatalf("RouteRequest should fallback to default, got error: %v", err)
	}
	if target != "default-a:8080" && target != "default-b:8080" {
		t.Fatalf("expected a default backend, got %s", target)
	}
	if entry == nil {
		t.Fatal("expected non-nil path entry")
	}
}

func TestRouteRequestFailsWithNoBackends(t *testing.T) {
	r := NewSymmetricRouter(60 * time.Second)
	defer r.Stop()

	_, _, err := r.RouteRequest("nonexistent", "txn-3")
	if err == nil {
		t.Fatal("expected error for unregistered service with no default")
	}
}

func TestExtractServiceFromPath(t *testing.T) {
	tests := []struct {
		path     string
		expected string
	}{
		{"/backend-a/api/orders", "backend-a"},
		{"/api/orders", "api"},
		{"/backend-b", "backend-b"},
		{"/", "_default"},
		{"", "_default"},
	}
	for _, tc := range tests {
		got := extractServiceFromPath(tc.path)
		if got != tc.expected {
			t.Errorf("extractServiceFromPath(%q) = %q, want %q", tc.path, got, tc.expected)
		}
	}
}

func TestRoundRobinRouting(t *testing.T) {
	r := NewSymmetricRouter(60 * time.Second)
	defer r.Stop()

	r.RegisterService("svc", []string{"host-a:8080", "host-b:8080", "host-c:8080"})

	targets := make(map[string]int)
	for i := 0; i < 6; i++ {
		_, target, err := r.RouteRequest("svc", "txn")
		if err != nil {
			t.Fatalf("RouteRequest failed on iteration %d: %v", i, err)
		}
		targets[target]++
	}

	if len(targets) < 2 {
		t.Fatalf("expected round-robin across multiple backends, only got: %v", targets)
	}
}

func TestGetRegisteredServices(t *testing.T) {
	r := NewSymmetricRouter(60 * time.Second)
	defer r.Stop()

	r.RegisterService("svc-a", []string{"a:8080"})
	r.RegisterService("svc-b", []string{"b:8080"})
	r.SetDefaultBackends([]string{"d:8080"})

	services := r.GetRegisteredServices()
	if len(services) != 3 {
		t.Fatalf("expected 3 entries, got %d: %v", len(services), services)
	}
	if services["_default"][0] != "d:8080" {
		t.Fatalf("expected default backend d:8080, got %v", services["_default"])
	}
}
