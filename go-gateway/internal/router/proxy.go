package router

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"net/http"
	"time"

	"gateway/internal/gateway"
	"gateway/internal/partition"
	"gateway/internal/ratelimit"
	"gateway/internal/txn"
)

type TransactionProxy struct {
	router       *SymmetricRouter
	tracker      *txn.TransactionTracker
	limiter      *ratelimit.BidirectionalLimiter
	fence        *partition.FenceManager
	gossip       *partition.GossipManager
	controlPlane *gateway.ControlPlaneClient
	nodeID       string
	client       *http.Client
}

func NewTransactionProxy(
	nodeID string,
	router *SymmetricRouter,
	tracker *txn.TransactionTracker,
	limiter *ratelimit.BidirectionalLimiter,
	fence *partition.FenceManager,
	gossip *partition.GossipManager,
	controlPlane *gateway.ControlPlaneClient,
) *TransactionProxy {
	return &TransactionProxy{
		router:       router,
		tracker:      tracker,
		limiter:      limiter,
		fence:        fence,
		gossip:       gossip,
		controlPlane: controlPlane,
		nodeID:       nodeID,
		client: &http.Client{
			Timeout: 30 * time.Second,
		},
	}
}

func (tp *TransactionProxy) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	service := r.Header.Get("X-Target-Service")
	if service == "" {
		// Extract first path segment as service name (e.g., /backend-a/orders -> "backend-a")
		service = extractServiceFromPath(r.URL.Path)
	}

	txnID := r.Header.Get("X-Transaction-ID")
	if txnID == "" {
		txnID = fmt.Sprintf("txn-%s-%d", tp.nodeID, time.Now().UnixNano())
	}

	// Step 1: Rate limit check (inbound)
	if !tp.limiter.Allow(service, ratelimit.Inbound) {
		http.Error(w, `{"error":"rate_limited","direction":"inbound"}`, http.StatusTooManyRequests)
		return
	}

	// Step 2: Check partition status
	if tp.gossip.IsDegraded() {
		w.Header().Set("X-Degraded-Mode", "true")
	}

	// Step 3: Acquire distributed lock via control plane
	var fenceToken uint64
	if tp.controlPlane != nil {
		ctx, cancel := context.WithTimeout(r.Context(), 5*time.Second)
		lockResp, err := tp.controlPlane.AcquireLock(ctx, service, tp.nodeID, 30000)
		cancel()

		if err != nil {
			log.Printf("[proxy] Lock acquire failed (falling back to local): %v", err)
			fenceToken = tp.fence.GetGeneration()
		} else if lockResp.Granted {
			fenceToken = lockResp.FenceToken
			tp.fence.UpdateFenceToken(service, fenceToken)
		} else {
			fenceToken = tp.fence.GetGeneration()
		}
	} else {
		fenceToken = tp.fence.GetGeneration()
	}

	// Step 4: Begin transaction
	if err := tp.tracker.Begin(txnID, fenceToken); err != nil {
		http.Error(w, fmt.Sprintf(`{"error":"txn_begin_failed","detail":"%s"}`, err), http.StatusInternalServerError)
		return
	}

	// Step 5: Route request (symmetric path)
	pathEntry, target, err := tp.router.RouteRequest(service, txnID)
	if err != nil {
		tp.tracker.Rollback(txnID)
		http.Error(w, fmt.Sprintf(`{"error":"routing_failed","detail":"%s"}`, err), http.StatusBadGateway)
		return
	}

	// Step 6: Read request body
	body, err := io.ReadAll(r.Body)
	if err != nil {
		tp.tracker.Rollback(txnID)
		http.Error(w, `{"error":"read_body_failed"}`, http.StatusBadRequest)
		return
	}

	// Step 7: Record forward in WAL
	if err := tp.tracker.RecordForward(txnID, target, body); err != nil {
		tp.tracker.Rollback(txnID)
		http.Error(w, `{"error":"wal_write_failed"}`, http.StatusInternalServerError)
		return
	}

	// Step 8: Rate limit check (outbound)
	if !tp.limiter.Allow(service, ratelimit.Outbound) {
		tp.tracker.Rollback(txnID)
		http.Error(w, `{"error":"rate_limited","direction":"outbound"}`, http.StatusTooManyRequests)
		return
	}

	// Step 9: Forward request to backend
	resp, respBody, err := tp.forwardRequest(r, target, txnID, body)
	if err != nil {
		tp.handleForwardFailure(r.Context(), txnID, service, err)
		tp.tracker.Rollback(txnID)
		tp.router.CompletePath(pathEntry.RequestID)
		http.Error(w, fmt.Sprintf(`{"error":"forward_failed","detail":"%s"}`, err), http.StatusBadGateway)
		return
	}

	// Step 10: Validate fence token
	if err := tp.fence.ValidateFenceToken(service, fenceToken); err != nil {
		tp.tracker.Rollback(txnID)
		tp.router.CompletePath(pathEntry.RequestID)
		http.Error(w, fmt.Sprintf(`{"error":"fence_validation_failed","detail":"%s"}`, err), http.StatusConflict)
		return
	}

	// Step 11: Record response in WAL
	if err := tp.tracker.RecordResponse(txnID, respBody); err != nil {
		log.Printf("[proxy] WAL response write failed for txn %s: %v", txnID, err)
	}

	// Step 12: Route response back (symmetric - reverse path)
	tp.router.RouteResponse(pathEntry.RequestID)

	// Step 13: Commit transaction
	if err := tp.tracker.Commit(txnID); err != nil {
		log.Printf("[proxy] commit failed for txn %s: %v", txnID, err)
	}

	// Step 14: Release distributed lock
	if tp.controlPlane != nil {
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		if err := tp.controlPlane.ReleaseLock(ctx, service, tp.nodeID, fenceToken); err != nil {
			log.Printf("[proxy] WARNING: lock release failed for txn %s (service=%s, token=%d): %v", txnID, service, fenceToken, err)
		}
		cancel()
	}

	// Step 15: Complete path (cleanup affinity entry)
	tp.router.CompletePath(pathEntry.RequestID)

	// Step 16: Write response
	w.Header().Set("X-Transaction-ID", txnID)
	w.Header().Set("X-Fence-Token", fmt.Sprintf("%d", fenceToken))
	w.Header().Set("X-Routed-Via", tp.nodeID)
	for k, vs := range resp.Header {
		for _, v := range vs {
			w.Header().Add(k, v)
		}
	}
	w.WriteHeader(resp.StatusCode)
	w.Write(respBody)
}

func (tp *TransactionProxy) handleForwardFailure(ctx context.Context, txnID, service string, forwardErr error) {
	if tp.controlPlane == nil {
		return
	}

	report := gateway.ExceptionReportReq{
		TransactionID: txnID,
		NodeID:        tp.nodeID,
		ServicePath:   service,
		ErrorType:     "forward_failure",
		ErrorDetail:   forwardErr.Error(),
		CallChain: []gateway.CallChainEntry{
			{
				ServiceID:   service,
				Operation:   "forward",
				StartTimeNs: time.Now().Add(-1 * time.Second).UnixNano(),
				EndTimeNs:   time.Now().UnixNano(),
				Status:      "failed",
			},
		},
		TimestampNs: time.Now().UnixNano(),
	}

	reportCtx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()

	if err := tp.controlPlane.ReportException(reportCtx, report); err != nil {
		log.Printf("[proxy] Failed to report exception for txn %s: %v", txnID, err)
	}
}

func (tp *TransactionProxy) forwardRequest(
	original *http.Request,
	target string,
	txnID string,
	body []byte,
) (*http.Response, []byte, error) {
	url := fmt.Sprintf("http://%s%s", target, original.URL.Path)
	req, err := http.NewRequest(original.Method, url, nil)
	if err != nil {
		return nil, nil, err
	}

	for k, vs := range original.Header {
		for _, v := range vs {
			req.Header.Add(k, v)
		}
	}
	req.Header.Set("X-Transaction-ID", txnID)
	req.Header.Set("X-Forwarded-By", tp.nodeID)

	if len(body) > 0 {
		req.Body = io.NopCloser(io.LimitReader(
			&bytesReader{data: body, pos: 0}, int64(len(body)),
		))
		req.ContentLength = int64(len(body))
	}

	resp, err := tp.client.Do(req)
	if err != nil {
		return nil, nil, err
	}
	defer resp.Body.Close()

	respBody, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, nil, err
	}

	return resp, respBody, nil
}

func (tp *TransactionProxy) HealthHandler(w http.ResponseWriter, r *http.Request) {
	status := map[string]interface{}{
		"node_id":                 tp.nodeID,
		"degraded":                tp.gossip.IsDegraded(),
		"alive_peers":             tp.gossip.GetAliveNodes(),
		"active_transactions":     len(tp.tracker.GetActive()),
		"rate_limiter_degraded":   tp.limiter.IsDegraded(),
		"control_plane_connected": tp.controlPlane != nil,
		"registered_backends":     tp.router.GetRegisteredServices(),
	}
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(status)
}

type bytesReader struct {
	data []byte
	pos  int
}

func (br *bytesReader) Read(p []byte) (n int, err error) {
	if br.pos >= len(br.data) {
		return 0, io.EOF
	}
	n = copy(p, br.data[br.pos:])
	br.pos += n
	return n, nil
}

func extractServiceFromPath(path string) string {
	// "/backend-a/api/orders" -> "backend-a"
	// "/api/orders" -> "api"
	if len(path) > 1 && path[0] == '/' {
		path = path[1:]
	}
	if idx := indexByte(path, '/'); idx > 0 {
		return path[:idx]
	}
	if path != "" {
		return path
	}
	return "_default"
}

func indexByte(s string, b byte) int {
	for i := range s {
		if s[i] == b {
			return i
		}
	}
	return -1
}

func (tp *TransactionProxy) AdminRegisterBackend(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, `{"error":"method_not_allowed"}`, http.StatusMethodNotAllowed)
		return
	}

	var req struct {
		Service  string   `json:"service"`
		Backends []string `json:"backends"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, `{"error":"invalid_json"}`, http.StatusBadRequest)
		return
	}

	if req.Service == "" || len(req.Backends) == 0 {
		http.Error(w, `{"error":"service and backends required"}`, http.StatusBadRequest)
		return
	}

	if req.Service == "_default" {
		tp.router.SetDefaultBackends(req.Backends)
	} else {
		tp.router.RegisterService(req.Service, req.Backends)
	}

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(map[string]interface{}{
		"registered": true,
		"service":    req.Service,
		"backends":   req.Backends,
	})
}
