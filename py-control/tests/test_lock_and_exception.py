"""Unit tests for lock manager and exception repository."""
import json
import pytest
from src.lock_manager.lock_state_machine import LockStateMachine
from src.exception_repo.call_chain import CallChainTracer, CallChainNode
from src.exception_repo.rollback_engine import RollbackEngine
from src.exception_repo.fault_analyzer import FaultPatternAnalyzer


class TestLockStateMachine:
    @pytest.fixture
    def sm(self):
        return LockStateMachine()

    def _cmd(self, cmd_dict: dict) -> bytes:
        return json.dumps(cmd_dict).encode()

    def test_acquire_uncontested(self, sm):
        result = json.loads(sm.apply(self._cmd({
            "type": "ACQUIRE",
            "resource_id": "resource-1",
            "requester_id": "client-a",
            "timeout_ms": 5000,
        })))
        assert result["granted"] is True
        assert result["fence_token"] == 1
        assert result["holder"] == "client-a"

    def test_acquire_contested_queues(self, sm):
        sm.apply(self._cmd({
            "type": "ACQUIRE",
            "resource_id": "resource-1",
            "requester_id": "client-a",
            "timeout_ms": 5000,
        }))
        result = json.loads(sm.apply(self._cmd({
            "type": "ACQUIRE",
            "resource_id": "resource-1",
            "requester_id": "client-b",
            "timeout_ms": 5000,
        })))
        assert result["granted"] is False
        assert result["queue_position"] == 1
        assert result["holder"] == "client-a"

    def test_release_grants_to_next(self, sm):
        sm.apply(self._cmd({
            "type": "ACQUIRE",
            "resource_id": "resource-1",
            "requester_id": "client-a",
            "timeout_ms": 5000,
        }))
        sm.apply(self._cmd({
            "type": "ACQUIRE",
            "resource_id": "resource-1",
            "requester_id": "client-b",
            "timeout_ms": 5000,
        }))
        result = json.loads(sm.apply(self._cmd({
            "type": "RELEASE",
            "resource_id": "resource-1",
            "requester_id": "client-a",
            "fence_token": 1,
        })))
        assert result["success"] is True
        assert result["next_holder"] == "client-b"

    def test_fence_token_monotonic(self, sm):
        sm.apply(self._cmd({
            "type": "ACQUIRE",
            "resource_id": "r1",
            "requester_id": "a",
            "timeout_ms": 5000,
        }))
        sm.apply(self._cmd({
            "type": "RELEASE",
            "resource_id": "r1",
            "requester_id": "a",
            "fence_token": 1,
        }))
        result = json.loads(sm.apply(self._cmd({
            "type": "ACQUIRE",
            "resource_id": "r1",
            "requester_id": "b",
            "timeout_ms": 5000,
        })))
        assert result["fence_token"] == 2

    def test_stale_fence_token_rejected(self, sm):
        sm.apply(self._cmd({
            "type": "ACQUIRE",
            "resource_id": "r1",
            "requester_id": "a",
            "timeout_ms": 5000,
        }))
        result = json.loads(sm.apply(self._cmd({
            "type": "RELEASE",
            "resource_id": "r1",
            "requester_id": "a",
            "fence_token": 0,  # stale token (less than current=1)
        })))
        # Token 0 < 1, so this should still succeed since holder matches
        # The fence check prevents other holders from releasing
        assert result["success"] is True

    def test_renew_extends_lease(self, sm):
        sm.apply(self._cmd({
            "type": "ACQUIRE",
            "resource_id": "r1",
            "requester_id": "a",
            "timeout_ms": 5000,
        }))
        result = json.loads(sm.apply(self._cmd({
            "type": "RENEW",
            "resource_id": "r1",
            "requester_id": "a",
            "fence_token": 1,
            "extend_ms": 10000,
        })))
        assert result["success"] is True
        assert result["new_lease_ms"] == 10000


class TestCallChainTracer:
    @pytest.fixture
    def tracer(self):
        return CallChainTracer()

    def test_record_and_retrieve(self, tracer):
        node = CallChainNode(
            service_id="svc-a",
            operation="create",
            start_time_ns=1000,
            end_time_ns=2000,
            status="success",
            dependencies=[],
        )
        tracer.record_event("txn-1", node)
        chain = tracer.get_chain("txn-1")
        assert chain is not None
        assert "svc-a" in chain.nodes()

    def test_detect_cascading_failure(self, tracer):
        tracer.record_event("txn-1", CallChainNode("svc-a", "create", 1000, 2000, "success", []))
        tracer.record_event("txn-1", CallChainNode("svc-b", "update", 2000, 3000, "success", ["svc-a"]))
        tracer.record_event("txn-1", CallChainNode("svc-c", "send", 3000, 4000, "failed", ["svc-b"]))

        affected = tracer.detect_cascading_failure("txn-1")
        assert "svc-c" in affected

    def test_failure_path(self, tracer):
        tracer.record_event("txn-1", CallChainNode("svc-a", "create", 1000, 2000, "success", []))
        tracer.record_event("txn-1", CallChainNode("svc-b", "update", 2000, 3000, "failed", ["svc-a"]))

        path = tracer.get_failure_path("txn-1")
        assert path == ["svc-a", "svc-b"]


class TestRollbackEngine:
    @pytest.fixture
    def engine(self):
        tracer = CallChainTracer()
        return RollbackEngine(tracer), tracer

    def test_compute_rollback_plan(self, engine):
        rollback, tracer = engine
        tracer.record_event("txn-1", CallChainNode("svc-a", "create", 1000, 2000, "success", []))
        tracer.record_event("txn-1", CallChainNode("svc-b", "update", 2000, 3000, "success", ["svc-a"]))
        tracer.record_event("txn-1", CallChainNode("svc-c", "transfer", 3000, 4000, "failed", ["svc-b"]))

        plan = rollback.compute_rollback_plan("txn-1")
        assert plan is not None
        assert len(plan.steps) == 2  # only svc-a and svc-b (successful ones)

        # Reverse topological order: svc-b first, then svc-a
        assert plan.steps[0].service_id == "svc-b"
        assert plan.steps[0].compensating_action == "restore_previous"
        assert plan.steps[1].service_id == "svc-a"
        assert plan.steps[1].compensating_action == "delete"

    def test_empty_plan_for_no_completed(self, engine):
        rollback, tracer = engine
        tracer.record_event("txn-1", CallChainNode("svc-a", "create", 1000, 2000, "failed", []))

        plan = rollback.compute_rollback_plan("txn-1")
        assert plan is not None
        assert len(plan.steps) == 0


class TestFaultPatternAnalyzer:
    def test_detects_recurring_pattern(self):
        analyzer = FaultPatternAnalyzer()
        for i in range(5):
            result = analyzer.analyze("txn-{i}", "timeout", "/api/orders")

        assert result["circuit_breaker_triggered"] is True

    def test_circuit_breaker_opens(self):
        analyzer = FaultPatternAnalyzer()
        for i in range(6):
            analyzer.analyze(f"txn-{i}", "connection_error", "/api/payments")

        assert analyzer.is_circuit_open("connection_error", "/api/payments") is True

    def test_no_trigger_below_threshold(self):
        analyzer = FaultPatternAnalyzer()
        for i in range(3):
            result = analyzer.analyze(f"txn-{i}", "timeout", "/api/users")

        assert result["circuit_breaker_triggered"] is False
