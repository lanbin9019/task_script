import json
import logging
from typing import Optional

from ..consensus.raft_engine import RaftEngine

logger = logging.getLogger(__name__)


class RaftLockManager:
    def __init__(self, raft_engine: RaftEngine):
        self.raft = raft_engine

    async def acquire(
        self, resource_id: str, requester_id: str, timeout_ms: int = 30000
    ) -> dict:
        if not self.raft.is_leader():
            return {
                "granted": False,
                "error": "not_leader",
                "leader_id": self.raft.get_leader_id(),
            }

        command = json.dumps({
            "type": "ACQUIRE",
            "resource_id": resource_id,
            "requester_id": requester_id,
            "timeout_ms": timeout_ms,
        }).encode()

        result = await self.raft.replicate(command)
        if result is None:
            return {"granted": False, "error": "replication_timeout"}

        return json.loads(result)

    async def release(
        self, resource_id: str, requester_id: str, fence_token: int = 0
    ) -> dict:
        if not self.raft.is_leader():
            return {
                "success": False,
                "error": "not_leader",
                "leader_id": self.raft.get_leader_id(),
            }

        command = json.dumps({
            "type": "RELEASE",
            "resource_id": resource_id,
            "requester_id": requester_id,
            "fence_token": fence_token,
        }).encode()

        result = await self.raft.replicate(command)
        if result is None:
            return {"success": False, "error": "replication_timeout"}

        return json.loads(result)

    async def renew(
        self, resource_id: str, requester_id: str, fence_token: int, extend_ms: int
    ) -> dict:
        if not self.raft.is_leader():
            return {
                "success": False,
                "error": "not_leader",
                "leader_id": self.raft.get_leader_id(),
            }

        command = json.dumps({
            "type": "RENEW",
            "resource_id": resource_id,
            "requester_id": requester_id,
            "fence_token": fence_token,
            "extend_ms": extend_ms,
        }).encode()

        result = await self.raft.replicate(command)
        if result is None:
            return {"success": False, "error": "replication_timeout"}

        return json.loads(result)
