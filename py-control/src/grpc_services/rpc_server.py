"""
HTTP-based RPC server for the Python control plane.
Exposes lock manager, exception repository, and gateway control endpoints
that Go gateway nodes call via JSON-over-HTTP.
"""
import json
import logging
from aiohttp import web

from ..lock_manager.lock_manager import RaftLockManager
from ..exception_repo.call_chain import CallChainTracer, CallChainNode
from ..exception_repo.rollback_engine import RollbackEngine
from ..exception_repo.fault_analyzer import FaultPatternAnalyzer

logger = logging.getLogger(__name__)


class RPCServer:
    def __init__(
        self,
        lock_manager: RaftLockManager,
        tracer: CallChainTracer,
        rollback_engine: RollbackEngine,
        fault_analyzer: FaultPatternAnalyzer,
        node_id: str,
    ):
        self.lock_manager = lock_manager
        self.tracer = tracer
        self.rollback = rollback_engine
        self.analyzer = fault_analyzer
        self.node_id = node_id
        self.registered_gateways: dict[str, dict] = {}

    def create_app(self) -> web.Application:
        app = web.Application()
        app.router.add_post("/rpc/lock/acquire", self.handle_lock_acquire)
        app.router.add_post("/rpc/lock/release", self.handle_lock_release)
        app.router.add_post("/rpc/lock/renew", self.handle_lock_renew)
        app.router.add_post("/rpc/exception/report", self.handle_exception_report)
        app.router.add_post("/rpc/exception/rollback_plan", self.handle_rollback_plan)
        app.router.add_post("/rpc/exception/record_chain", self.handle_record_chain)
        app.router.add_post("/rpc/control/register", self.handle_register)
        app.router.add_post("/rpc/control/heartbeat", self.handle_heartbeat)
        app.router.add_get("/rpc/control/cluster_state", self.handle_cluster_state)
        app.router.add_get("/health", self.handle_health)
        return app

    async def handle_lock_acquire(self, request: web.Request) -> web.Response:
        body = await request.json()
        result = await self.lock_manager.acquire(
            resource_id=body["resource_id"],
            requester_id=body["requester_id"],
            timeout_ms=body.get("timeout_ms", 30000),
        )
        return web.json_response(result)

    async def handle_lock_release(self, request: web.Request) -> web.Response:
        body = await request.json()
        result = await self.lock_manager.release(
            resource_id=body["resource_id"],
            requester_id=body["requester_id"],
            fence_token=body.get("fence_token", 0),
        )
        return web.json_response(result)

    async def handle_lock_renew(self, request: web.Request) -> web.Response:
        body = await request.json()
        result = await self.lock_manager.renew(
            resource_id=body["resource_id"],
            requester_id=body["requester_id"],
            fence_token=body.get("fence_token", 0),
            extend_ms=body.get("extend_ms", 30000),
        )
        return web.json_response(result)

    async def handle_exception_report(self, request: web.Request) -> web.Response:
        body = await request.json()
        txn_id = body["transaction_id"]

        for entry in body.get("call_chain", []):
            node = CallChainNode(
                service_id=entry["service_id"],
                operation=entry["operation"],
                start_time_ns=entry.get("start_time_ns", 0),
                end_time_ns=entry.get("end_time_ns", 0),
                status=entry.get("status", "failed"),
                dependencies=entry.get("dependencies", []),
            )
            self.tracer.record_event(txn_id, node)

        analysis = self.analyzer.analyze(
            transaction_id=txn_id,
            error_type=body.get("error_type", "unknown"),
            service_path=body.get("service_path", ""),
        )

        rollback_id = ""
        if analysis.get("circuit_breaker_triggered"):
            plan = self.rollback.compute_rollback_plan(txn_id)
            if plan:
                rollback_id = f"rb-{txn_id}"

        return web.json_response({
            "received": True,
            "rollback_id": rollback_id,
            "analysis": analysis,
        })

    async def handle_rollback_plan(self, request: web.Request) -> web.Response:
        body = await request.json()
        txn_id = body["transaction_id"]

        plan = self.rollback.compute_rollback_plan(txn_id)
        if plan is None:
            return web.json_response(
                {"transaction_id": txn_id, "steps": [], "error": "no_call_chain"},
                status=404,
            )

        steps = []
        for step in plan.steps:
            steps.append({
                "order": step.order,
                "service_id": step.service_id,
                "compensating_action": step.compensating_action,
                "payload": step.payload.decode("utf-8", errors="replace"),
            })

        return web.json_response({
            "transaction_id": plan.transaction_id,
            "steps": steps,
        })

    async def handle_record_chain(self, request: web.Request) -> web.Response:
        body = await request.json()
        txn_id = body["transaction_id"]
        entry = body["entry"]

        node = CallChainNode(
            service_id=entry["service_id"],
            operation=entry["operation"],
            start_time_ns=entry.get("start_time_ns", 0),
            end_time_ns=entry.get("end_time_ns", 0),
            status=entry.get("status", "pending"),
            dependencies=entry.get("dependencies", []),
        )
        self.tracer.record_event(txn_id, node)

        return web.json_response({"recorded": True})

    async def handle_register(self, request: web.Request) -> web.Response:
        body = await request.json()
        node_id = body["node_id"]
        self.registered_gateways[node_id] = {
            "http_port": body.get("http_port"),
            "grpc_port": body.get("grpc_port"),
            "registered_at": body.get("timestamp_ns", 0),
        }
        logger.info(f"Gateway node registered: {node_id}")

        return web.json_response({
            "accepted": True,
            "cluster_nodes": list(self.registered_gateways.keys()),
        })

    async def handle_heartbeat(self, request: web.Request) -> web.Response:
        body = await request.json()
        node_id = body["node_id"]

        if node_id in self.registered_gateways:
            self.registered_gateways[node_id]["last_heartbeat"] = body.get("timestamp_ns", 0)
            self.registered_gateways[node_id]["generation"] = body.get("generation", 0)

        is_leader = self.lock_manager.raft.is_leader()
        leader_id = self.lock_manager.raft.get_leader_id() or self.node_id

        return web.json_response({
            "acknowledged": True,
            "leader_id": leader_id,
            "is_leader": is_leader,
        })

    async def handle_cluster_state(self, request: web.Request) -> web.Response:
        return web.json_response({
            "node_id": self.node_id,
            "is_leader": self.lock_manager.raft.is_leader(),
            "leader_id": self.lock_manager.raft.get_leader_id(),
            "registered_gateways": self.registered_gateways,
            "raft_term": self.lock_manager.raft.state.current_term,
            "raft_role": self.lock_manager.raft.state.role.value,
        })

    async def handle_health(self, request: web.Request) -> web.Response:
        return web.json_response({
            "status": "ok",
            "node_id": self.node_id,
            "is_leader": self.lock_manager.raft.is_leader(),
            "raft_role": self.lock_manager.raft.state.role.value,
            "raft_term": self.lock_manager.raft.state.current_term,
            "registered_gateways": len(self.registered_gateways),
        })
