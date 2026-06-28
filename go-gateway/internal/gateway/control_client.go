package gateway

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"net/http"
	"sync"
	"time"
)

type LockResponse struct {
	Granted       bool   `json:"granted"`
	FenceToken    uint64 `json:"fence_token"`
	LeaseMs       int64  `json:"lease_ms"`
	Holder        string `json:"holder"`
	QueuePosition int32  `json:"queue_position"`
	Error         string `json:"error,omitempty"`
	LeaderID      string `json:"leader_id,omitempty"`
}

type ReleaseResponse struct {
	Success    bool   `json:"success"`
	NextHolder string `json:"next_holder"`
	Error      string `json:"error,omitempty"`
}

type RollbackStepResp struct {
	Order              int32  `json:"order"`
	ServiceID          string `json:"service_id"`
	CompensatingAction string `json:"compensating_action"`
	Payload            string `json:"payload"`
}

type RollbackPlanResp struct {
	TransactionID string             `json:"transaction_id"`
	Steps         []RollbackStepResp `json:"steps"`
}

type ExceptionReportReq struct {
	TransactionID string           `json:"transaction_id"`
	NodeID        string           `json:"node_id"`
	ServicePath   string           `json:"service_path"`
	ErrorType     string           `json:"error_type"`
	ErrorDetail   string           `json:"error_detail"`
	CallChain     []CallChainEntry `json:"call_chain"`
	TimestampNs   int64            `json:"timestamp_ns"`
}

type CallChainEntry struct {
	ServiceID    string   `json:"service_id"`
	Operation    string   `json:"operation"`
	StartTimeNs  int64   `json:"start_time_ns"`
	EndTimeNs    int64   `json:"end_time_ns"`
	Status       string   `json:"status"`
	Dependencies []string `json:"dependencies"`
}

type ControlPlaneClient struct {
	mu        sync.RWMutex
	nodeID    string
	addresses []string
	leaderIdx int
	client    *http.Client
}

func NewControlPlaneClient(nodeID string, addresses []string) *ControlPlaneClient {
	return &ControlPlaneClient{
		nodeID:    nodeID,
		addresses: addresses,
		leaderIdx: 0,
		client: &http.Client{
			Timeout: 10 * time.Second,
		},
	}
}

func (c *ControlPlaneClient) getBaseURL() string {
	c.mu.RLock()
	defer c.mu.RUnlock()
	if len(c.addresses) == 0 {
		return ""
	}
	addr := c.addresses[c.leaderIdx%len(c.addresses)]
	return fmt.Sprintf("http://%s", addr)
}

func (c *ControlPlaneClient) rotateLeader() {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.leaderIdx = (c.leaderIdx + 1) % len(c.addresses)
}

func (c *ControlPlaneClient) callWithRetry(ctx context.Context, method, path string, body interface{}) ([]byte, error) {
	var lastErr error
	for attempt := 0; attempt < len(c.addresses); attempt++ {
		base := c.getBaseURL()
		if base == "" {
			return nil, fmt.Errorf("no control plane addresses configured")
		}

		result, err := c.doRequest(ctx, method, base+path, body)
		if err == nil {
			return result, nil
		}
		lastErr = err
		log.Printf("[control-client] Request to %s%s failed: %v, trying next node", base, path, err)
		c.rotateLeader()
	}
	return nil, fmt.Errorf("all control plane nodes failed: %w", lastErr)
}

func (c *ControlPlaneClient) doRequest(ctx context.Context, method, url string, body interface{}) ([]byte, error) {
	var reqBody io.Reader
	if body != nil {
		data, err := json.Marshal(body)
		if err != nil {
			return nil, fmt.Errorf("marshal request: %w", err)
		}
		reqBody = bytes.NewReader(data)
	}

	req, err := http.NewRequestWithContext(ctx, method, url, reqBody)
	if err != nil {
		return nil, err
	}
	req.Header.Set("Content-Type", "application/json")

	resp, err := c.client.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()

	respBody, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, fmt.Errorf("read response: %w", err)
	}

	if resp.StatusCode >= 400 {
		return nil, fmt.Errorf("control plane returned %d: %s", resp.StatusCode, string(respBody))
	}

	return respBody, nil
}

func (c *ControlPlaneClient) AcquireLock(ctx context.Context, resourceID, requesterID string, timeoutMs int64) (*LockResponse, error) {
	payload := map[string]interface{}{
		"resource_id":  resourceID,
		"requester_id": requesterID,
		"timeout_ms":   timeoutMs,
	}

	data, err := c.callWithRetry(ctx, "POST", "/rpc/lock/acquire", payload)
	if err != nil {
		return nil, err
	}

	var resp LockResponse
	if err := json.Unmarshal(data, &resp); err != nil {
		return nil, fmt.Errorf("unmarshal lock response: %w", err)
	}

	return &resp, nil
}

func (c *ControlPlaneClient) ReleaseLock(ctx context.Context, resourceID, requesterID string, fenceToken uint64) (*ReleaseResponse, error) {
	payload := map[string]interface{}{
		"resource_id":  resourceID,
		"requester_id": requesterID,
		"fence_token":  fenceToken,
	}

	data, err := c.callWithRetry(ctx, "POST", "/rpc/lock/release", payload)
	if err != nil {
		return nil, err
	}

	var resp ReleaseResponse
	if err := json.Unmarshal(data, &resp); err != nil {
		return nil, fmt.Errorf("unmarshal release response: %w", err)
	}

	return &resp, nil
}

func (c *ControlPlaneClient) ReportException(ctx context.Context, report ExceptionReportReq) error {
	_, err := c.callWithRetry(ctx, "POST", "/rpc/exception/report", report)
	return err
}

func (c *ControlPlaneClient) GetRollbackPlan(ctx context.Context, txnID string) (*RollbackPlanResp, error) {
	payload := map[string]interface{}{
		"transaction_id": txnID,
	}

	data, err := c.callWithRetry(ctx, "POST", "/rpc/exception/rollback_plan", payload)
	if err != nil {
		return nil, err
	}

	var resp RollbackPlanResp
	if err := json.Unmarshal(data, &resp); err != nil {
		return nil, fmt.Errorf("unmarshal rollback plan: %w", err)
	}

	return &resp, nil
}

func (c *ControlPlaneClient) RegisterNode(ctx context.Context, httpPort, grpcPort int) error {
	payload := map[string]interface{}{
		"node_id":   c.nodeID,
		"http_port": httpPort,
		"grpc_port": grpcPort,
	}

	_, err := c.callWithRetry(ctx, "POST", "/rpc/control/register", payload)
	return err
}

func (c *ControlPlaneClient) Heartbeat(ctx context.Context, generation uint64) error {
	payload := map[string]interface{}{
		"node_id":      c.nodeID,
		"generation":   generation,
		"timestamp_ns": time.Now().UnixNano(),
	}

	_, err := c.callWithRetry(ctx, "POST", "/rpc/control/heartbeat", payload)
	return err
}
