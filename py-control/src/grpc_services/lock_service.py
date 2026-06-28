import grpc
import json
import logging
from concurrent import futures

from ..lock_manager.lock_manager import RaftLockManager

logger = logging.getLogger(__name__)


class LockManagerServicer:
    """gRPC servicer for the Lock Manager - Python serves, Go calls."""

    def __init__(self, lock_manager: RaftLockManager):
        self.lock_manager = lock_manager

    async def Acquire(self, request, context):
        result = await self.lock_manager.acquire(
            resource_id=request.resource_id,
            requester_id=request.requester_id,
            timeout_ms=request.timeout_ms,
        )

        if result.get("error") == "not_leader":
            context.set_code(grpc.StatusCode.UNAVAILABLE)
            leader = result.get("leader_id", "unknown")
            context.set_details(f"Not leader. Leader: {leader}")
            return self._empty_lock_response()

        return self._build_lock_response(result)

    async def Release(self, request, context):
        result = await self.lock_manager.release(
            resource_id=request.resource_id,
            requester_id=request.requester_id,
            fence_token=request.fence_token,
        )

        if result.get("error") == "not_leader":
            context.set_code(grpc.StatusCode.UNAVAILABLE)
            context.set_details(f"Not leader. Leader: {result.get('leader_id', 'unknown')}")
            return self._empty_release_response()

        return {
            "success": result.get("success", False),
            "next_holder": result.get("next_holder", ""),
        }

    async def Renew(self, request, context):
        result = await self.lock_manager.renew(
            resource_id=request.resource_id,
            requester_id=request.requester_id,
            fence_token=request.fence_token,
            extend_ms=request.extend_ms,
        )

        if result.get("error") == "not_leader":
            context.set_code(grpc.StatusCode.UNAVAILABLE)
            context.set_details(f"Not leader. Leader: {result.get('leader_id', 'unknown')}")
            return {"success": False, "new_lease_ms": 0}

        return {
            "success": result.get("success", False),
            "new_lease_ms": result.get("new_lease_ms", 0),
        }

    def _build_lock_response(self, result: dict) -> dict:
        return {
            "granted": result.get("granted", False),
            "fence_token": result.get("fence_token", 0),
            "lease_duration_ms": result.get("lease_ms", 0),
            "lock_holder": result.get("holder", ""),
            "queue_position": result.get("queue_position", -1),
        }

    def _empty_lock_response(self) -> dict:
        return {
            "granted": False,
            "fence_token": 0,
            "lease_duration_ms": 0,
            "lock_holder": "",
            "queue_position": -1,
        }

    def _empty_release_response(self) -> dict:
        return {"success": False, "next_holder": ""}
