"""
Integration test: verifies Python control plane RPC server starts and
responds to all endpoints that Go gateway calls.
"""
import asyncio
import time
import pytest
import sys
import os

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))

from aiohttp import ClientSession
from src.consensus.raft_state import RaftState
from src.consensus.raft_engine import RaftEngine, VoteRequest, VoteResponse, AppendEntriesRequest, AppendEntriesResponse
from src.consensus.raft_transport import RaftTransport
from src.lock_manager.lock_state_machine import LockStateMachine
from src.lock_manager.lock_manager import RaftLockManager
from src.exception_repo.call_chain import CallChainTracer
from src.exception_repo.rollback_engine import RollbackEngine
from src.exception_repo.fault_analyzer import FaultPatternAnalyzer
from src.grpc_services.rpc_server import RPCServer
from aiohttp import web


class TestControlPlaneRPC:
    """Test the full RPC server with simulated single-node leader."""

    @pytest.fixture
    def event_loop(self):
        loop = asyncio.new_event_loop()
        yield loop
        loop.close()

    def _run(self, coro):
        """Run an async test in a fresh event loop."""
        return asyncio.run(coro)

    def test_full_rpc_flow(self):
        """Start control plane, elect leader, verify lock/exception RPCs work."""
        self._run(self._full_rpc_flow())

    async def _full_rpc_flow(self):
        # Create a single-node Raft that auto-becomes leader (no peers needed for majority of 1)
        state_machine = LockStateMachine()
        raft_state = RaftState(node_id="solo-leader", peers=[])

        async def noop_vote(peer, req):
            return None
        async def noop_append(peer, req):
            return None

        raft_engine = RaftEngine(
            state=raft_state,
            state_machine=state_machine,
            send_vote_request=noop_vote,
            send_append_entries=noop_append,
        )

        # Force leader state for testing
        await raft_engine._start_election()  # With 0 peers, majority = 1 (self), auto-wins

        lock_manager = RaftLockManager(raft_engine)
        tracer = CallChainTracer()
        rollback_engine = RollbackEngine(tracer)
        fault_analyzer = FaultPatternAnalyzer()

        rpc_server = RPCServer(
            lock_manager=lock_manager,
            tracer=tracer,
            rollback_engine=rollback_engine,
            fault_analyzer=fault_analyzer,
            node_id="solo-leader",
        )

        # Start web server
        app = rpc_server.create_app()
        runner = web.AppRunner(app)
        await runner.setup()
        site = web.TCPSite(runner, "127.0.0.1", 18090)
        await site.start()

        try:
            async with ClientSession() as session:
                # Test health
                async with session.get("http://127.0.0.1:18090/health") as resp:
                    assert resp.status == 200
                    data = await resp.json()
                    assert data["node_id"] == "solo-leader"
                    assert data["is_leader"] is True

                # Test lock acquire (should succeed since we're leader)
                async with session.post("http://127.0.0.1:18090/rpc/lock/acquire", json={
                    "resource_id": "test-res",
                    "requester_id": "gateway-1",
                    "timeout_ms": 5000,
                }) as resp:
                    assert resp.status == 200
                    data = await resp.json()
                    assert data["granted"] is True
                    assert data["fence_token"] == 1
                    assert data["holder"] == "gateway-1"

                # Test lock acquire by another requester (should queue)
                async with session.post("http://127.0.0.1:18090/rpc/lock/acquire", json={
                    "resource_id": "test-res",
                    "requester_id": "gateway-2",
                    "timeout_ms": 5000,
                }) as resp:
                    data = await resp.json()
                    assert data["granted"] is False
                    assert data["queue_position"] == 1

                # Test lock release (should grant to gateway-2)
                async with session.post("http://127.0.0.1:18090/rpc/lock/release", json={
                    "resource_id": "test-res",
                    "requester_id": "gateway-1",
                    "fence_token": 1,
                }) as resp:
                    data = await resp.json()
                    assert data["success"] is True
                    assert data["next_holder"] == "gateway-2"

                # Test register gateway
                async with session.post("http://127.0.0.1:18090/rpc/control/register", json={
                    "node_id": "gateway-1",
                    "http_port": 8080,
                    "grpc_port": 7100,
                }) as resp:
                    data = await resp.json()
                    assert data["accepted"] is True

                # Test heartbeat
                async with session.post("http://127.0.0.1:18090/rpc/control/heartbeat", json={
                    "node_id": "gateway-1",
                    "generation": 1,
                    "timestamp_ns": time.time_ns(),
                }) as resp:
                    data = await resp.json()
                    assert data["acknowledged"] is True

                # Test exception report
                async with session.post("http://127.0.0.1:18090/rpc/exception/report", json={
                    "transaction_id": "txn-001",
                    "node_id": "gateway-1",
                    "service_path": "/api/orders",
                    "error_type": "timeout",
                    "error_detail": "backend timed out",
                    "call_chain": [
                        {
                            "service_id": "order-svc",
                            "operation": "create",
                            "start_time_ns": 1000,
                            "end_time_ns": 2000,
                            "status": "success",
                            "dependencies": [],
                        },
                        {
                            "service_id": "payment-svc",
                            "operation": "debit",
                            "start_time_ns": 2000,
                            "end_time_ns": 3000,
                            "status": "failed",
                            "dependencies": ["order-svc"],
                        },
                    ],
                }) as resp:
                    data = await resp.json()
                    assert data["received"] is True

                # Test get rollback plan (should return plan for txn-001)
                async with session.post("http://127.0.0.1:18090/rpc/exception/rollback_plan", json={
                    "transaction_id": "txn-001",
                }) as resp:
                    data = await resp.json()
                    assert data["transaction_id"] == "txn-001"
                    assert len(data["steps"]) == 1  # only order-svc was successful
                    assert data["steps"][0]["service_id"] == "order-svc"
                    assert data["steps"][0]["compensating_action"] == "delete"

        finally:
            await runner.cleanup()


class TestRaftTransportIntegration:
    """Test Raft inter-node communication over HTTP."""

    def test_vote_request_over_http(self):
        asyncio.run(self._test_vote())

    async def _test_vote(self):
        # Node A (server)
        state_a = RaftState(node_id="node-a", peers=["127.0.0.1:18191"])
        sm_a = LockStateMachine()
        engine_a = RaftEngine(state=state_a, state_machine=sm_a,
                              send_vote_request=lambda p, r: None,
                              send_append_entries=lambda p, r: None)
        transport_a = RaftTransport(engine_a, [])
        await transport_a.start()

        app_a = web.Application()
        app_a.router.add_routes(transport_a.create_routes())
        runner_a = web.AppRunner(app_a)
        await runner_a.setup()
        site_a = web.TCPSite(runner_a, "127.0.0.1", 18191)
        await site_a.start()

        # Node B (client)
        state_b = RaftState(node_id="node-b", peers=["127.0.0.1:18191"])
        sm_b = LockStateMachine()
        engine_b = RaftEngine(state=state_b, state_machine=sm_b,
                              send_vote_request=lambda p, r: None,
                              send_append_entries=lambda p, r: None)
        transport_b = RaftTransport(engine_b, ["127.0.0.1:18191"])
        await transport_b.start()

        try:
            # B requests vote from A
            req = VoteRequest(term=1, candidate_id="node-b", last_log_index=0, last_log_term=0)
            resp = await transport_b.send_vote_request("127.0.0.1:18191", req)

            assert resp is not None
            assert resp.vote_granted is True
            assert resp.term == 1
        finally:
            await transport_a.stop()
            await transport_b.stop()
            await runner_a.cleanup()
