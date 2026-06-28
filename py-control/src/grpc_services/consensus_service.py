import logging

from ..consensus.raft_engine import (
    RaftEngine, VoteRequest, VoteResponse,
    AppendEntriesRequest, AppendEntriesResponse,
)
from ..consensus.raft_state import LogEntry

logger = logging.getLogger(__name__)


class RaftConsensusServicer:
    """gRPC servicer for Raft consensus internal communication."""

    def __init__(self, raft_engine: RaftEngine):
        self.raft = raft_engine

    async def RequestVote(self, request, context):
        req = VoteRequest(
            term=request.term,
            candidate_id=request.candidate_id,
            last_log_index=request.last_log_index,
            last_log_term=request.last_log_term,
        )
        resp = await self.raft.handle_vote_request(req)
        return {"term": resp.term, "vote_granted": resp.vote_granted}

    async def AppendEntries(self, request, context):
        entries = []
        for e in request.entries:
            entries.append(LogEntry(
                term=e.term,
                index=e.index,
                command=e.command,
            ))

        req = AppendEntriesRequest(
            term=request.term,
            leader_id=request.leader_id,
            prev_log_index=request.prev_log_index,
            prev_log_term=request.prev_log_term,
            entries=entries,
            leader_commit=request.leader_commit,
        )
        resp = await self.raft.handle_append_entries(req)
        return {
            "term": resp.term,
            "success": resp.success,
            "match_index": resp.match_index,
        }

    async def InstallSnapshot(self, request, context):
        if request.term < self.raft.state.current_term:
            return {"term": self.raft.state.current_term, "success": False}

        self.raft.sm.restore(request.data)
        self.raft.state.commit_index = request.last_included_index
        self.raft.state.last_applied = request.last_included_index

        return {"term": self.raft.state.current_term, "success": True}
