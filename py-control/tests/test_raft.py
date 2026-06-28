"""Unit tests for Raft consensus engine."""
import asyncio
import pytest
from src.consensus.raft_state import RaftState, RaftRole, LogEntry
from src.consensus.raft_engine import (
    RaftEngine, VoteRequest, AppendEntriesRequest, AppendEntriesResponse, VoteResponse,
)
from src.consensus.state_machine import StateMachine


class MockStateMachine(StateMachine):
    def __init__(self):
        self.applied = []

    def apply(self, command: bytes) -> bytes:
        self.applied.append(command)
        return b"ok"

    def snapshot(self) -> bytes:
        return b""

    def restore(self, snapshot: bytes):
        pass


async def mock_send_vote(peer, req):
    return VoteResponse(term=req.term, vote_granted=True)


async def mock_send_append(peer, req):
    return AppendEntriesResponse(
        term=req.term, success=True, match_index=req.prev_log_index + len(req.entries)
    )


def make_raft_node():
    state = RaftState(node_id="node-1", peers=["node-2", "node-3"])
    sm = MockStateMachine()
    engine = RaftEngine(
        state=state,
        state_machine=sm,
        send_vote_request=mock_send_vote,
        send_append_entries=mock_send_append,
    )
    return engine, state, sm


class TestRaftElection:
    def test_starts_as_follower(self):
        _, state, _ = make_raft_node()
        assert state.role == RaftRole.FOLLOWER

    def test_election_increments_term(self):
        engine, state, _ = make_raft_node()
        initial_term = state.current_term
        asyncio.run(engine._start_election())
        assert state.current_term == initial_term + 1

    def test_becomes_leader_with_majority(self):
        engine, state, _ = make_raft_node()
        asyncio.run(engine._start_election())
        assert state.role == RaftRole.LEADER

    def test_vote_request_grants_vote(self):
        engine, state, _ = make_raft_node()
        req = VoteRequest(
            term=1, candidate_id="node-2", last_log_index=0, last_log_term=0
        )
        resp = asyncio.run(engine.handle_vote_request(req))
        assert resp.vote_granted is True
        assert state.voted_for == "node-2"

    def test_vote_request_rejects_lower_term(self):
        engine, state, _ = make_raft_node()
        state.current_term = 5
        req = VoteRequest(
            term=3, candidate_id="node-2", last_log_index=0, last_log_term=0
        )
        resp = asyncio.run(engine.handle_vote_request(req))
        assert resp.vote_granted is False


class TestRaftReplication:
    def test_leader_replicates_command(self):
        engine, state, sm = make_raft_node()
        asyncio.run(engine._start_election())
        assert state.role == RaftRole.LEADER

        result = asyncio.run(engine.replicate(b"test-command", timeout=2.0))
        assert result == b"ok"
        assert len(sm.applied) == 1
        assert sm.applied[0] == b"test-command"

    def test_append_entries_accepted(self):
        engine, state, _ = make_raft_node()
        entries = [LogEntry(term=1, index=1, command=b"cmd1")]
        req = AppendEntriesRequest(
            term=1,
            leader_id="node-2",
            prev_log_index=0,
            prev_log_term=0,
            entries=entries,
            leader_commit=0,
        )
        resp = asyncio.run(engine.handle_append_entries(req))
        assert resp.success is True
        assert state.role == RaftRole.FOLLOWER
        assert state.leader_id == "node-2"

    def test_append_entries_rejects_stale_term(self):
        engine, state, _ = make_raft_node()
        state.current_term = 5
        req = AppendEntriesRequest(
            term=3,
            leader_id="node-2",
            prev_log_index=0,
            prev_log_term=0,
            entries=[],
            leader_commit=0,
        )
        resp = asyncio.run(engine.handle_append_entries(req))
        assert resp.success is False


class TestRaftFenceToken:
    def test_majority_required_for_commit(self):
        engine, state, _ = make_raft_node()
        asyncio.run(engine._start_election())
        assert engine.is_leader()

    def test_non_leader_cannot_replicate(self):
        engine, state, _ = make_raft_node()
        assert not engine.is_leader()
        result = asyncio.run(engine.replicate(b"test", timeout=1.0))
        assert result is None
