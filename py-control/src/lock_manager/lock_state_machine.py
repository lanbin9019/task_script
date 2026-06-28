import json
import time
from collections import deque
from dataclasses import dataclass, field
from typing import Optional

from ..consensus.state_machine import StateMachine


@dataclass
class LockRecord:
    resource_id: str
    holder: str
    fence_token: int
    acquired_at: float
    lease_ms: int
    generation: int


@dataclass
class LockResult:
    granted: bool
    fence_token: int = 0
    lease_ms: int = 0
    holder: str = ""
    queue_position: int = -1


class LockStateMachine(StateMachine):
    def __init__(self):
        self.locks: dict[str, LockRecord] = {}
        self.fence_counters: dict[str, int] = {}
        self.wait_queues: dict[str, deque] = {}
        self.node_generations: dict[str, int] = {}
        self._default_lease_ms = 30000

    def apply(self, command: bytes) -> bytes:
        cmd = json.loads(command)
        cmd_type = cmd["type"]

        if cmd_type == "ACQUIRE":
            result = self._handle_acquire(cmd)
        elif cmd_type == "RELEASE":
            result = self._handle_release(cmd)
        elif cmd_type == "RENEW":
            result = self._handle_renew(cmd)
        elif cmd_type == "EXPIRE_CHECK":
            result = self._handle_expire_check(cmd)
        else:
            result = {"error": f"unknown command type: {cmd_type}"}

        return json.dumps(result).encode()

    def _handle_acquire(self, cmd: dict) -> dict:
        resource_id = cmd["resource_id"]
        requester_id = cmd["requester_id"]
        timeout_ms = cmd.get("timeout_ms", self._default_lease_ms)

        self._expire_stale_lock(resource_id)

        if resource_id not in self.locks:
            fence_token = self._next_fence_token(resource_id)
            self.locks[resource_id] = LockRecord(
                resource_id=resource_id,
                holder=requester_id,
                fence_token=fence_token,
                acquired_at=time.time(),
                lease_ms=timeout_ms,
                generation=self.node_generations.get(requester_id, 0),
            )
            return {
                "granted": True,
                "fence_token": fence_token,
                "lease_ms": timeout_ms,
                "holder": requester_id,
                "queue_position": 0,
            }

        lock = self.locks[resource_id]
        if lock.holder == requester_id:
            return {
                "granted": True,
                "fence_token": lock.fence_token,
                "lease_ms": lock.lease_ms,
                "holder": requester_id,
                "queue_position": 0,
            }

        queue = self.wait_queues.setdefault(resource_id, deque())
        if requester_id not in queue:
            queue.append(requester_id)

        position = list(queue).index(requester_id) + 1
        return {
            "granted": False,
            "fence_token": 0,
            "lease_ms": 0,
            "holder": lock.holder,
            "queue_position": position,
        }

    def _handle_release(self, cmd: dict) -> dict:
        resource_id = cmd["resource_id"]
        requester_id = cmd["requester_id"]
        fence_token = cmd.get("fence_token", 0)

        lock = self.locks.get(resource_id)
        if not lock:
            return {"success": False, "next_holder": ""}

        if lock.holder != requester_id:
            return {"success": False, "next_holder": lock.holder}

        if fence_token > 0 and fence_token < lock.fence_token:
            return {"success": False, "next_holder": lock.holder}

        del self.locks[resource_id]
        next_holder = self._grant_to_next(resource_id)

        return {"success": True, "next_holder": next_holder}

    def _handle_renew(self, cmd: dict) -> dict:
        resource_id = cmd["resource_id"]
        requester_id = cmd["requester_id"]
        fence_token = cmd.get("fence_token", 0)
        extend_ms = cmd.get("extend_ms", self._default_lease_ms)

        lock = self.locks.get(resource_id)
        if not lock or lock.holder != requester_id:
            return {"success": False, "new_lease_ms": 0}

        if fence_token > 0 and fence_token < lock.fence_token:
            return {"success": False, "new_lease_ms": 0}

        lock.acquired_at = time.time()
        lock.lease_ms = extend_ms
        return {"success": True, "new_lease_ms": extend_ms}

    def _handle_expire_check(self, cmd: dict) -> dict:
        now = time.time()
        expired = []
        for rid, lock in list(self.locks.items()):
            elapsed = (now - lock.acquired_at) * 1000
            if elapsed > lock.lease_ms:
                expired.append(rid)
                del self.locks[rid]
                self._grant_to_next(rid)
        return {"expired": expired}

    def _expire_stale_lock(self, resource_id: str):
        lock = self.locks.get(resource_id)
        if lock:
            elapsed = (time.time() - lock.acquired_at) * 1000
            if elapsed > lock.lease_ms:
                del self.locks[resource_id]

    def _next_fence_token(self, resource_id: str) -> int:
        current = self.fence_counters.get(resource_id, 0)
        current += 1
        self.fence_counters[resource_id] = current
        return current

    def _grant_to_next(self, resource_id: str) -> str:
        queue = self.wait_queues.get(resource_id)
        if not queue:
            return ""

        next_holder = queue.popleft()
        fence_token = self._next_fence_token(resource_id)
        self.locks[resource_id] = LockRecord(
            resource_id=resource_id,
            holder=next_holder,
            fence_token=fence_token,
            acquired_at=time.time(),
            lease_ms=self._default_lease_ms,
            generation=self.node_generations.get(next_holder, 0),
        )
        return next_holder

    def snapshot(self) -> bytes:
        data = {
            "locks": {k: vars(v) for k, v in self.locks.items()},
            "fence_counters": self.fence_counters,
            "wait_queues": {k: list(v) for k, v in self.wait_queues.items()},
            "node_generations": self.node_generations,
        }
        return json.dumps(data).encode()

    def restore(self, snapshot: bytes):
        data = json.loads(snapshot)
        self.locks = {}
        for k, v in data["locks"].items():
            self.locks[k] = LockRecord(**v)
        self.fence_counters = data["fence_counters"]
        self.wait_queues = {k: deque(v) for k, v in data["wait_queues"].items()}
        self.node_generations = data["node_generations"]
