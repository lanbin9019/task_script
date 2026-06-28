"""
Control Plane Node - Main Entry Point.

Starts:
1. Raft consensus engine with HTTP-based inter-node transport
2. Lock Manager (backed by Raft for linearizability)
3. Exception Repository (call chain + rollback engine)
4. HTTP RPC server for Go gateway communication
"""
import asyncio
import logging
import os
import signal
import json
from typing import Optional

from aiohttp import web

from .consensus.raft_state import RaftState
from .consensus.raft_engine import (
    RaftEngine, VoteRequest, VoteResponse,
    AppendEntriesRequest, AppendEntriesResponse,
)
from .consensus.raft_transport import RaftTransport
from .lock_manager.lock_state_machine import LockStateMachine
from .lock_manager.lock_manager import RaftLockManager
from .exception_repo.call_chain import CallChainTracer
from .exception_repo.rollback_engine import RollbackEngine
from .exception_repo.fault_analyzer import FaultPatternAnalyzer
from .grpc_services.rpc_server import RPCServer

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(name)s] %(levelname)s: %(message)s",
)
logger = logging.getLogger(__name__)


class ControlPlaneNode:
    def __init__(self, node_id: str, peers: list[str], grpc_port: int, raft_port: int):
        self.node_id = node_id
        self.peers = peers
        self.grpc_port = grpc_port
        self.raft_port = raft_port

        # Core state machine and Raft
        self.state_machine = LockStateMachine()
        self.raft_state = RaftState(node_id=node_id, peers=peers)

        # Raft engine (transport callbacks will be set after transport creation)
        self.raft_engine: Optional[RaftEngine] = None
        self.raft_transport: Optional[RaftTransport] = None

        # Business services
        self.lock_manager: Optional[RaftLockManager] = None
        self.call_chain_tracer = CallChainTracer()
        self.rollback_engine = RollbackEngine(self.call_chain_tracer)
        self.fault_analyzer = FaultPatternAnalyzer()

        # Servers
        self.rpc_server: Optional[RPCServer] = None
        self._runner: Optional[web.AppRunner] = None
        self._raft_runner: Optional[web.AppRunner] = None

    async def start(self):
        logger.info(f"Starting control plane node: {self.node_id}")
        logger.info(f"  Peers: {self.peers}")
        logger.info(f"  RPC port (for Go gateways): {self.grpc_port}")
        logger.info(f"  Raft port (for peer consensus): {self.raft_port}")

        # 1. Create Raft engine with transport
        self.raft_engine = RaftEngine(
            state=self.raft_state,
            state_machine=self.state_machine,
            send_vote_request=self._placeholder_vote,
            send_append_entries=self._placeholder_append,
        )

        # 2. Create transport (needs raft_engine reference)
        self.raft_transport = RaftTransport(self.raft_engine, self.peers)
        await self.raft_transport.start()

        # 3. Patch the Raft engine to use actual transport
        self.raft_engine._send_vote_request = self.raft_transport.send_vote_request
        self.raft_engine._send_append_entries = self.raft_transport.send_append_entries

        # 4. Create Lock Manager
        self.lock_manager = RaftLockManager(self.raft_engine)

        # 5. Create RPC server for Go gateways
        self.rpc_server = RPCServer(
            lock_manager=self.lock_manager,
            tracer=self.call_chain_tracer,
            rollback_engine=self.rollback_engine,
            fault_analyzer=self.fault_analyzer,
            node_id=self.node_id,
        )

        # 6. Start Raft consensus RPC server (inter-node)
        raft_app = web.Application()
        raft_app.router.add_routes(self.raft_transport.create_routes())

        self._raft_runner = web.AppRunner(raft_app)
        await self._raft_runner.setup()
        raft_site = web.TCPSite(self._raft_runner, "0.0.0.0", self.raft_port)
        await raft_site.start()
        logger.info(f"  Raft transport server listening on :{self.raft_port}")

        # 7. Start RPC server for Go gateways
        rpc_app = self.rpc_server.create_app()
        self._runner = web.AppRunner(rpc_app)
        await self._runner.setup()
        site = web.TCPSite(self._runner, "0.0.0.0", self.grpc_port)
        await site.start()
        logger.info(f"  RPC server listening on :{self.grpc_port}")

        # 8. Start Raft background loop
        raft_task = asyncio.create_task(self.raft_engine.run())

        # 9. Start lock expiration checker
        expire_task = asyncio.create_task(self._expire_loop())

        logger.info(f"==============================")
        logger.info(f"Control plane node {self.node_id} is READY")
        logger.info(f"  Lock Manager: active")
        logger.info(f"  Exception Repository: active")
        logger.info(f"  Raft Consensus: running")
        logger.info(f"==============================")

        try:
            await asyncio.gather(raft_task, expire_task)
        except asyncio.CancelledError:
            logger.info("Control plane shutting down")

    async def stop(self):
        self.raft_engine.stop()
        if self.raft_transport:
            await self.raft_transport.stop()
        if self._runner:
            await self._runner.cleanup()
        if self._raft_runner:
            await self._raft_runner.cleanup()
        logger.info(f"Control plane node {self.node_id} stopped")

    async def _placeholder_vote(self, peer, req):
        return None

    async def _placeholder_append(self, peer, req):
        return None

    async def _expire_loop(self):
        """Periodically check for expired locks (leader only)."""
        while True:
            await asyncio.sleep(5)
            try:
                if self.raft_engine.is_leader():
                    command = json.dumps({"type": "EXPIRE_CHECK"}).encode()
                    await self.raft_engine.replicate(command, timeout=2.0)
            except Exception as e:
                logger.debug(f"Expire check error: {e}")


def main():
    node_id = os.environ.get("NODE_ID", "control-1")
    peers_str = os.environ.get("PEERS", "control-2:9091,control-3:9091")
    grpc_port = int(os.environ.get("GRPC_PORT", "9090"))
    raft_port = int(os.environ.get("RAFT_PORT", "9091"))

    peers = [p.strip() for p in peers_str.split(",") if p.strip()]

    node = ControlPlaneNode(
        node_id=node_id,
        peers=peers,
        grpc_port=grpc_port,
        raft_port=raft_port,
    )

    loop = asyncio.new_event_loop()
    asyncio.set_event_loop(loop)

    def handle_shutdown():
        logger.info("Shutdown signal received")
        loop.create_task(node.stop())

    for sig in (signal.SIGINT, signal.SIGTERM):
        try:
            loop.add_signal_handler(sig, handle_shutdown)
        except NotImplementedError:
            signal.signal(sig, lambda s, f: handle_shutdown())

    try:
        loop.run_until_complete(node.start())
    except KeyboardInterrupt:
        loop.run_until_complete(node.stop())
    finally:
        loop.close()


if __name__ == "__main__":
    main()
