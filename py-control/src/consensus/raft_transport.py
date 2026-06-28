"""
HTTP-based transport for Raft consensus RPCs between control plane nodes.
Handles RequestVote and AppendEntries communication.
"""
import json
import logging
from typing import Optional

import aiohttp
from aiohttp import web

from .raft_state import RaftState, LogEntry, RaftRole
from .raft_engine import (
    RaftEngine,
    VoteRequest,
    VoteResponse,
    AppendEntriesRequest,
    AppendEntriesResponse,
)

logger = logging.getLogger(__name__)


class RaftTransport:
    """HTTP-based transport for Raft RPCs between control plane peers."""

    def __init__(self, raft_engine: RaftEngine, peers: list[str]):
        self.raft = raft_engine
        self.peers = peers
        self._session: Optional[aiohttp.ClientSession] = None

    async def start(self):
        self._session = aiohttp.ClientSession(
            timeout=aiohttp.ClientTimeout(total=2.0)
        )

    async def stop(self):
        if self._session:
            await self._session.close()

    def create_routes(self) -> list:
        """Return aiohttp route definitions for the Raft RPC endpoints."""
        return [
            web.post("/raft/vote", self.handle_vote_request),
            web.post("/raft/append_entries", self.handle_append_entries),
            web.get("/raft/status", self.handle_status),
        ]

    # ============ Server-side handlers ============

    async def handle_vote_request(self, request: web.Request) -> web.Response:
        body = await request.json()
        req = VoteRequest(
            term=body["term"],
            candidate_id=body["candidate_id"],
            last_log_index=body["last_log_index"],
            last_log_term=body["last_log_term"],
        )

        resp = await self.raft.handle_vote_request(req)

        return web.json_response({
            "term": resp.term,
            "vote_granted": resp.vote_granted,
        })

    async def handle_append_entries(self, request: web.Request) -> web.Response:
        body = await request.json()
        entries = []
        for e in body.get("entries", []):
            entries.append(LogEntry(
                term=e["term"],
                index=e["index"],
                command=e["command"].encode("latin-1") if isinstance(e["command"], str) else bytes(e["command"]),
            ))

        req = AppendEntriesRequest(
            term=body["term"],
            leader_id=body["leader_id"],
            prev_log_index=body["prev_log_index"],
            prev_log_term=body["prev_log_term"],
            entries=entries,
            leader_commit=body["leader_commit"],
        )

        resp = await self.raft.handle_append_entries(req)

        return web.json_response({
            "term": resp.term,
            "success": resp.success,
            "match_index": resp.match_index,
        })

    async def handle_status(self, request: web.Request) -> web.Response:
        return web.json_response({
            "node_id": self.raft.state.node_id,
            "role": self.raft.state.role.value,
            "term": self.raft.state.current_term,
            "leader_id": self.raft.state.leader_id,
            "commit_index": self.raft.state.commit_index,
            "last_log_index": self.raft.state.last_log_index(),
        })

    # ============ Client-side RPC calls ============

    async def send_vote_request(self, peer: str, req: VoteRequest) -> Optional[VoteResponse]:
        if not self._session:
            return None

        url = f"http://{peer}/raft/vote"
        payload = {
            "term": req.term,
            "candidate_id": req.candidate_id,
            "last_log_index": req.last_log_index,
            "last_log_term": req.last_log_term,
        }

        try:
            async with self._session.post(url, json=payload) as resp:
                if resp.status == 200:
                    data = await resp.json()
                    return VoteResponse(
                        term=data["term"],
                        vote_granted=data["vote_granted"],
                    )
                else:
                    logger.debug(f"Vote request to {peer} returned {resp.status}")
                    return None
        except Exception as e:
            logger.debug(f"Vote request to {peer} failed: {e}")
            return None

    async def send_append_entries(self, peer: str, req: AppendEntriesRequest) -> Optional[AppendEntriesResponse]:
        if not self._session:
            return None

        url = f"http://{peer}/raft/append_entries"
        entries_data = []
        for e in req.entries:
            entries_data.append({
                "term": e.term,
                "index": e.index,
                "command": e.command.decode("latin-1"),
            })

        payload = {
            "term": req.term,
            "leader_id": req.leader_id,
            "prev_log_index": req.prev_log_index,
            "prev_log_term": req.prev_log_term,
            "entries": entries_data,
            "leader_commit": req.leader_commit,
        }

        try:
            async with self._session.post(url, json=payload) as resp:
                if resp.status == 200:
                    data = await resp.json()
                    return AppendEntriesResponse(
                        term=data["term"],
                        success=data["success"],
                        match_index=data["match_index"],
                    )
                else:
                    logger.debug(f"AppendEntries to {peer} returned {resp.status}")
                    return None
        except Exception as e:
            logger.debug(f"AppendEntries to {peer} failed: {e}")
            return None
