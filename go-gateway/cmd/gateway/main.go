package main

import (
	"context"
	"fmt"
	"log"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"gateway/internal/gateway"
	"gateway/internal/partition"
	"gateway/internal/ratelimit"
	"gateway/internal/router"
	"gateway/internal/txn"
)

type Config struct {
	NodeID        string
	Peers         []string
	ControlPlanes []string
	Backends      map[string][]string
	ListenPort    int
	GRPCPort      int
	WALDir        string
}

func loadConfig() Config {
	nodeID := getEnv("NODE_ID", "gateway-1")
	peersStr := getEnv("PEERS", "")
	controlStr := getEnv("CONTROL_PLANES", "control-1:9090")
	backendsStr := getEnv("BACKENDS", "")
	listenPort := getEnvInt("LISTEN_PORT", 8080)
	grpcPort := getEnvInt("GRPC_PORT", 7100)
	walDir := getEnv("WAL_DIR", "./data/wal")

	var peers []string
	if peersStr != "" {
		for _, p := range strings.Split(peersStr, ",") {
			if trimmed := strings.TrimSpace(p); trimmed != "" {
				peers = append(peers, trimmed)
			}
		}
	}

	var controlPlanes []string
	if controlStr != "" {
		for _, p := range strings.Split(controlStr, ",") {
			if trimmed := strings.TrimSpace(p); trimmed != "" {
				controlPlanes = append(controlPlanes, trimmed)
			}
		}
	}

	// Parse BACKENDS: format is "service=host:port,host:port;service2=host:port"
	// Or simple format: "host:port,host:port" (registers as default pool)
	backends := make(map[string][]string)
	if backendsStr != "" {
		for _, segment := range strings.Split(backendsStr, ";") {
			segment = strings.TrimSpace(segment)
			if segment == "" {
				continue
			}
			parts := strings.SplitN(segment, "=", 2)
			if len(parts) == 2 {
				svc := strings.TrimSpace(parts[0])
				for _, addr := range strings.Split(parts[1], ",") {
					if trimmed := strings.TrimSpace(addr); trimmed != "" {
						backends[svc] = append(backends[svc], trimmed)
					}
				}
			} else {
				for _, addr := range strings.Split(segment, ",") {
					if trimmed := strings.TrimSpace(addr); trimmed != "" {
						backends["_default"] = append(backends["_default"], trimmed)
					}
				}
			}
		}
	}

	return Config{
		NodeID:        nodeID,
		Peers:         peers,
		ControlPlanes: controlPlanes,
		Backends:      backends,
		ListenPort:    listenPort,
		GRPCPort:      grpcPort,
		WALDir:        walDir,
	}
}

func main() {
	cfg := loadConfig()

	log.Printf("[gateway] Starting node %s", cfg.NodeID)
	log.Printf("[gateway]   Peers: %v", cfg.Peers)
	log.Printf("[gateway]   Control planes: %v", cfg.ControlPlanes)
	log.Printf("[gateway]   HTTP port: %d", cfg.ListenPort)
	log.Printf("[gateway]   Peer sync port: %d", cfg.GRPCPort)

	// 1. Initialize WAL
	wal, err := txn.NewWAL(cfg.WALDir)
	if err != nil {
		log.Fatalf("Failed to initialize WAL: %v", err)
	}
	defer wal.Close()
	log.Printf("[gateway] WAL initialized at %s", cfg.WALDir)

	// 2. Initialize Transaction Tracker (replays WAL on startup)
	tracker, err := txn.NewTransactionTracker(wal)
	if err != nil {
		log.Fatalf("Failed to initialize transaction tracker: %v", err)
	}
	log.Printf("[gateway] Transaction tracker ready (recovered %d active txns)", len(tracker.GetActive()))

	// 3. Initialize Rate Limiter
	limiter := ratelimit.NewBidirectionalLimiter(cfg.NodeID, 1000, 100)
	log.Printf("[gateway] Bidirectional rate limiter ready (capacity=1000, rate=100/s)")

	// 4. Initialize Gossip Manager with degraded mode callback
	gossipCallback := func(degraded bool) {
		if degraded {
			limiter.EnterDegradedMode()
			log.Printf("[gateway] PARTITION: Rate limiter entered degraded mode")
		} else {
			limiter.ExitDegradedMode()
			log.Printf("[gateway] HEALED: Rate limiter exited degraded mode")
		}
	}
	gossip := partition.NewGossipManager(cfg.NodeID, cfg.Peers, gossipCallback)
	gossip.Start()
	defer gossip.Stop()
	log.Printf("[gateway] Gossip manager started (peers=%d)", len(cfg.Peers))

	// 5. Initialize Fence Manager
	fence := partition.NewFenceManager()
	log.Printf("[gateway] Fence manager ready (generation=%d)", fence.GetGeneration())

	// 6. Initialize Symmetric Router
	symmetricRouter := router.NewSymmetricRouter(60 * time.Second)
	defer symmetricRouter.Stop()
	log.Printf("[gateway] Symmetric router ready (TTL=60s)")

	// 6b. Register backend services
	for svc, addrs := range cfg.Backends {
		if svc == "_default" {
			symmetricRouter.SetDefaultBackends(addrs)
			log.Printf("[gateway] Registered default backend pool: %v", addrs)
		} else {
			symmetricRouter.RegisterService(svc, addrs)
			log.Printf("[gateway] Registered service '%s' backends: %v", svc, addrs)
		}
	}

	// 7. Connect to Python Control Plane
	var controlClient *gateway.ControlPlaneClient
	if len(cfg.ControlPlanes) > 0 {
		controlClient = gateway.NewControlPlaneClient(cfg.NodeID, cfg.ControlPlanes)
		log.Printf("[gateway] Control plane client initialized (targets=%v)", cfg.ControlPlanes)

		// Register this gateway node with the control plane
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		if err := controlClient.RegisterNode(ctx, cfg.ListenPort, cfg.GRPCPort); err != nil {
			log.Printf("[gateway] WARNING: Failed to register with control plane: %v", err)
		} else {
			log.Printf("[gateway] Registered with control plane successfully")
		}
		cancel()
	}

	// 8. Initialize Transaction Proxy (central HTTP handler)
	proxy := router.NewTransactionProxy(
		cfg.NodeID,
		symmetricRouter,
		tracker,
		limiter,
		fence,
		gossip,
		controlClient,
	)

	// 9. Initialize Peer Sync Server (gossip + CRDT counter sync between gateways)
	peerSync := gateway.NewPeerSyncServer(cfg.NodeID, gossip, limiter)

	// 10. Initialize Peer Sync Client (active gossip + counter push to peers)
	peerClient := gateway.NewPeerSyncClient(cfg.NodeID, cfg.Peers, gossip, limiter)
	peerClient.Start()
	defer peerClient.Stop()
	log.Printf("[gateway] Peer sync client started")

	// 11. Start peer sync HTTP server (inter-gateway communication)
	peerServer := &http.Server{
		Addr:    fmt.Sprintf(":%d", cfg.GRPCPort),
		Handler: peerSync.Handler(),
	}
	go func() {
		log.Printf("[gateway] Peer sync server listening on :%d", cfg.GRPCPort)
		if err := peerServer.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			log.Printf("[gateway] Peer sync server error: %v", err)
		}
	}()

	// 12. Start heartbeat loop to control plane
	stopHeartbeat := make(chan struct{})
	if controlClient != nil {
		go func() {
			ticker := time.NewTicker(5 * time.Second)
			defer ticker.Stop()
			for {
				select {
				case <-stopHeartbeat:
					return
				case <-ticker.C:
					ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
					if err := controlClient.Heartbeat(ctx, gossip.GetGeneration()); err != nil {
						log.Printf("[gateway] Heartbeat to control plane failed: %v", err)
					}
					cancel()
				}
			}
		}()
	}

	// 13. Set up main HTTP server (client-facing)
	mux := http.NewServeMux()
	mux.HandleFunc("/health", proxy.HealthHandler)
	mux.HandleFunc("/admin/backends", proxy.AdminRegisterBackend)
	mux.Handle("/", proxy)

	server := &http.Server{
		Addr:         fmt.Sprintf(":%d", cfg.ListenPort),
		Handler:      mux,
		ReadTimeout:  30 * time.Second,
		WriteTimeout: 30 * time.Second,
		IdleTimeout:  120 * time.Second,
	}

	go func() {
		log.Printf("[gateway] HTTP server listening on :%d", cfg.ListenPort)
		if err := server.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			log.Fatalf("HTTP server error: %v", err)
		}
	}()

	log.Printf("[gateway] ==============================")
	log.Printf("[gateway] Node %s is FULLY OPERATIONAL", cfg.NodeID)
	log.Printf("[gateway] ==============================")

	// 14. Wait for shutdown signal
	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)
	sig := <-sigCh

	log.Printf("[gateway] Received signal %v, shutting down...", sig)

	close(stopHeartbeat)

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	peerServer.Shutdown(ctx)
	server.Shutdown(ctx)

	log.Printf("[gateway] Node %s shutdown complete", cfg.NodeID)
}

func getEnv(key, defaultVal string) string {
	if val := os.Getenv(key); val != "" {
		return val
	}
	return defaultVal
}

func getEnvInt(key string, defaultVal int) int {
	val := os.Getenv(key)
	if val == "" {
		return defaultVal
	}
	var result int
	fmt.Sscanf(val, "%d", &result)
	if result == 0 {
		return defaultVal
	}
	return result
}
