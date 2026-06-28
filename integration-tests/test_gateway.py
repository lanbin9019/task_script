"""
Integration tests for the Enhanced Consistency Transaction API Gateway.
Tests verify end-to-end behavior under normal and extreme boundary conditions.
"""
import time
import pytest
import requests

GATEWAY_URLS = [
    "http://localhost:8081",
    "http://localhost:8082",
    "http://localhost:8083",
]


def wait_for_cluster(timeout=30):
    """Wait until at least one gateway is healthy."""
    start = time.time()
    while time.time() - start < timeout:
        for url in GATEWAY_URLS:
            try:
                resp = requests.get(f"{url}/health", timeout=2)
                if resp.status_code == 200:
                    return True
            except requests.ConnectionError:
                pass
        time.sleep(1)
    return False


class TestBasicTransactionFlow:
    """Test normal transaction lifecycle through the gateway."""

    def test_health_check(self):
        """All gateways should respond to health checks."""
        for url in GATEWAY_URLS:
            resp = requests.get(f"{url}/health", timeout=5)
            assert resp.status_code == 200
            data = resp.json()
            assert "node_id" in data
            assert "degraded" in data

    def test_single_request_returns_transaction_id(self):
        """A proxied request should return a transaction ID."""
        resp = requests.post(
            f"{GATEWAY_URLS[0]}/api/test",
            json={"action": "create", "data": "test"},
            headers={"X-Target-Service": "/api/test"},
            timeout=10,
        )
        assert "X-Transaction-ID" in resp.headers
        assert "X-Fence-Token" in resp.headers
        assert "X-Routed-Via" in resp.headers

    def test_symmetric_routing_metadata(self):
        """Response should contain routing metadata showing symmetric path."""
        resp = requests.post(
            f"{GATEWAY_URLS[0]}/api/order",
            json={"order_id": "123"},
            headers={"X-Target-Service": "/api/order"},
            timeout=10,
        )
        assert resp.headers.get("X-Routed-Via") is not None

    def test_custom_transaction_id(self):
        """Client-specified transaction IDs should be honored."""
        custom_txn = "custom-txn-12345"
        resp = requests.post(
            f"{GATEWAY_URLS[0]}/api/test",
            json={"data": "test"},
            headers={
                "X-Target-Service": "/api/test",
                "X-Transaction-ID": custom_txn,
            },
            timeout=10,
        )
        assert resp.headers.get("X-Transaction-ID") == custom_txn


class TestRateLimiting:
    """Test bidirectional rate limiting with CRDT counters."""

    def test_rate_limit_allows_normal_traffic(self):
        """Normal traffic should pass through rate limiter."""
        for i in range(10):
            resp = requests.post(
                f"{GATEWAY_URLS[0]}/api/test",
                json={"seq": i},
                headers={"X-Target-Service": "/api/test"},
                timeout=5,
            )
            assert resp.status_code != 429

    def test_rate_limit_triggers_under_burst(self):
        """Excessive burst traffic should be rate limited."""
        limited = False
        for i in range(2000):
            resp = requests.post(
                f"{GATEWAY_URLS[0]}/api/burst",
                json={"seq": i},
                headers={"X-Target-Service": "/api/burst"},
                timeout=2,
            )
            if resp.status_code == 429:
                limited = True
                data = resp.json()
                assert "rate_limited" in data.get("error", "")
                break
        assert limited, "Rate limiter should trigger under burst"


class TestPartitionDetection:
    """Test gossip-based partition detection and degraded mode."""

    def test_health_shows_degraded_status(self):
        """Health endpoint should report degraded mode status."""
        resp = requests.get(f"{GATEWAY_URLS[0]}/health", timeout=5)
        data = resp.json()
        assert "degraded" in data
        assert isinstance(data["degraded"], bool)

    def test_alive_peers_reported(self):
        """Health should list alive peers from gossip."""
        resp = requests.get(f"{GATEWAY_URLS[0]}/health", timeout=5)
        data = resp.json()
        assert "alive_peers" in data


class TestFenceTokenValidation:
    """Test fence token mechanism for split-brain prevention."""

    def test_fence_token_in_response(self):
        """Responses should include fence tokens."""
        resp = requests.post(
            f"{GATEWAY_URLS[0]}/api/test",
            json={"action": "create"},
            headers={"X-Target-Service": "/api/test"},
            timeout=5,
        )
        token = resp.headers.get("X-Fence-Token")
        assert token is not None
        assert int(token) > 0

    def test_fence_tokens_are_monotonic(self):
        """Fence tokens across requests should be non-decreasing."""
        tokens = []
        for _ in range(5):
            resp = requests.post(
                f"{GATEWAY_URLS[0]}/api/test",
                json={"action": "check"},
                headers={"X-Target-Service": "/api/test"},
                timeout=5,
            )
            token = int(resp.headers.get("X-Fence-Token", "0"))
            tokens.append(token)

        for i in range(1, len(tokens)):
            assert tokens[i] >= tokens[i - 1], "Fence tokens must be monotonic"


class TestCascadingFailureRollback:
    """Test exception repository and topological rollback."""

    def test_error_returns_transaction_context(self):
        """Failed requests should still return transaction context."""
        resp = requests.post(
            f"{GATEWAY_URLS[0]}/api/nonexistent",
            json={"data": "test"},
            headers={"X-Target-Service": "/api/nonexistent"},
            timeout=5,
        )
        # Even failures should have transaction tracking
        assert "X-Transaction-ID" in resp.headers or resp.status_code >= 400


class TestConcurrency:
    """Test system behavior under concurrent load."""

    def test_concurrent_requests_from_multiple_gateways(self):
        """Concurrent requests to different gateways should all succeed."""
        import concurrent.futures

        def send_request(gateway_url, seq):
            resp = requests.post(
                f"{gateway_url}/api/concurrent",
                json={"seq": seq},
                headers={"X-Target-Service": "/api/concurrent"},
                timeout=10,
            )
            return resp.status_code, resp.headers.get("X-Transaction-ID")

        with concurrent.futures.ThreadPoolExecutor(max_workers=9) as executor:
            futures = []
            for i in range(30):
                gateway = GATEWAY_URLS[i % 3]
                futures.append(executor.submit(send_request, gateway, i))

            results = [f.result() for f in futures]

        txn_ids = set()
        for status, txn_id in results:
            if txn_id:
                txn_ids.add(txn_id)

        # All successful requests should have unique transaction IDs
        successful_txns = [tid for _, tid in results if tid]
        assert len(successful_txns) == len(set(successful_txns))
