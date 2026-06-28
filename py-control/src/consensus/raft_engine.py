import asyncio
import logging
import time
from dataclasses import dataclass
from typing import Optional, Callable, Awaitable

from .raft_state import RaftState, RaftRole, LogEntry
from .state_machine import StateMachine

logger = logging.getLogger(__name__)


@dataclass
class VoteRequest:
    term: int
    candidate_id: str
    last_log_index: int
    last_log_term: int


@dataclass
class VoteResponse:
    term: int
    vote_granted: bool


@dataclass
class AppendEntriesRequest:
    term: int
    leader_id: str
    prev_log_index: int
    prev_log_term: int
    entries: list[LogEntry]
    leader_commit: int


@dataclass
class AppendEntriesResponse:
    term: int
    success: bool
    match_index: int


class PendingCommand:
    def __init__(self, index: int):
        self.index = index
        self.future: asyncio.Future = asyncio.get_running_loop().create_future()


class RaftEngine:
    def __init__(
        self,
        state: RaftState,
        state_machine: StateMachine,
        send_vote_request: Callable[[str, VoteRequest], Awaitable[Optional[VoteResponse]]],
        send_append_entries: Callable[[str, AppendEntriesRequest], Awaitable[Optional[AppendEntriesResponse]]],
    ):
        self.state = state
        self.sm = state_machine
        self._send_vote_request = send_vote_request
        self._send_append_entries = send_append_entries
        self._pending: dict[int, PendingCommand] = {}
        self._running = False

    async def run(self):
        self._running = True
        logger.info(f"Raft node {self.state.node_id} starting as {self.state.role.value}")

        while self._running:
            if self.state.role == RaftRole.LEADER:
                await self._leader_tick()
                await asyncio.sleep(0.05)
            elif self.state.role == RaftRole.FOLLOWER:
                if self.state.election_timed_out():
                    await self._start_election()
                await asyncio.sleep(0.01)
            elif self.state.role == RaftRole.CANDIDATE:
                if self.state.election_timed_out():
                    await self._start_election()
                await asyncio.sleep(0.01)

    def stop(self):
        self._running = False

    def is_leader(self) -> bool:
        return self.state.role == RaftRole.LEADER

    def get_leader_id(self) -> Optional[str]:
        return self.state.leader_id

    async def replicate(self, command: bytes, timeout: float = 5.0) -> Optional[bytes]:
        if not self.is_leader():
            return None

        entry = LogEntry(
            term=self.state.current_term,
            index=self.state.last_log_index() + 1,
            command=command,
        )
        self.state.log.append(entry)

        pending = PendingCommand(entry.index)
        self._pending[entry.index] = pending

        await self._replicate_to_peers()
        self._advance_commit_index()
        self._apply_committed()

        try:
            if pending.future.done():
                return pending.future.result()
            result = await asyncio.wait_for(pending.future, timeout=timeout)
            return result
        except asyncio.TimeoutError:
            self._pending.pop(entry.index, None)
            return None

    async def handle_vote_request(self, req: VoteRequest) -> VoteResponse:
        if req.term > self.state.current_term:
            self._step_down(req.term)

        if req.term < self.state.current_term:
            return VoteResponse(term=self.state.current_term, vote_granted=False)

        log_ok = (
            req.last_log_term > self.state.last_log_term()
            or (
                req.last_log_term == self.state.last_log_term()
                and req.last_log_index >= self.state.last_log_index()
            )
        )

        can_vote = self.state.voted_for is None or self.state.voted_for == req.candidate_id

        if log_ok and can_vote:
            self.state.voted_for = req.candidate_id
            self.state.reset_election_timer()
            return VoteResponse(term=self.state.current_term, vote_granted=True)

        return VoteResponse(term=self.state.current_term, vote_granted=False)

    async def handle_append_entries(self, req: AppendEntriesRequest) -> AppendEntriesResponse:
        if req.term > self.state.current_term:
            self._step_down(req.term)

        if req.term < self.state.current_term:
            return AppendEntriesResponse(
                term=self.state.current_term, success=False, match_index=0
            )

        self.state.reset_election_timer()
        self.state.leader_id = req.leader_id
        self.state.role = RaftRole.FOLLOWER

        if req.prev_log_index > 0:
            if req.prev_log_index > self.state.last_log_index():
                return AppendEntriesResponse(
                    term=self.state.current_term,
                    success=False,
                    match_index=self.state.last_log_index(),
                )
            if self.state.get_log_term(req.prev_log_index) != req.prev_log_term:
                self.state.log = self.state.log[: req.prev_log_index - 1]
                return AppendEntriesResponse(
                    term=self.state.current_term,
                    success=False,
                    match_index=self.state.last_log_index(),
                )

        for entry in req.entries:
            if entry.index <= self.state.last_log_index():
                if self.state.get_log_term(entry.index) != entry.term:
                    self.state.log = self.state.log[: entry.index - 1]
                    self.state.log.append(entry)
            else:
                self.state.log.append(entry)

        if req.leader_commit > self.state.commit_index:
            self.state.commit_index = min(req.leader_commit, self.state.last_log_index())
            self._apply_committed()

        return AppendEntriesResponse(
            term=self.state.current_term,
            success=True,
            match_index=self.state.last_log_index(),
        )

    async def _start_election(self):
        self.state.current_term += 1
        self.state.role = RaftRole.CANDIDATE
        self.state.voted_for = self.state.node_id
        self.state.reset_election_timer()

        logger.info(
            f"Node {self.state.node_id} starting election for term {self.state.current_term}"
        )

        votes = 1
        req = VoteRequest(
            term=self.state.current_term,
            candidate_id=self.state.node_id,
            last_log_index=self.state.last_log_index(),
            last_log_term=self.state.last_log_term(),
        )

        tasks = [self._send_vote_request(peer, req) for peer in self.state.peers]
        responses = await asyncio.gather(*tasks, return_exceptions=True)

        for resp in responses:
            if isinstance(resp, Exception) or resp is None:
                continue
            if resp.term > self.state.current_term:
                self._step_down(resp.term)
                return
            if resp.vote_granted:
                votes += 1

        if votes >= self.state.majority and self.state.role == RaftRole.CANDIDATE:
            self._become_leader()

    def _become_leader(self):
        logger.info(
            f"Node {self.state.node_id} became leader for term {self.state.current_term}"
        )
        self.state.role = RaftRole.LEADER
        self.state.leader_id = self.state.node_id

        next_idx = self.state.last_log_index() + 1
        for peer in self.state.peers:
            self.state.next_index[peer] = next_idx
            self.state.match_index[peer] = 0

    def _step_down(self, new_term: int):
        self.state.current_term = new_term
        self.state.role = RaftRole.FOLLOWER
        self.state.voted_for = None
        self.state.reset_election_timer()

    async def _leader_tick(self):
        await self._replicate_to_peers()
        self._advance_commit_index()
        self._apply_committed()

    async def _replicate_to_peers(self):
        tasks = [self._replicate_to_peer(peer) for peer in self.state.peers]
        await asyncio.gather(*tasks, return_exceptions=True)

    async def _replicate_to_peer(self, peer: str):
        next_idx = self.state.next_index.get(peer, 1)
        prev_log_index = next_idx - 1
        prev_log_term = self.state.get_log_term(prev_log_index)

        entries = self.state.log[next_idx - 1:] if next_idx - 1 < len(self.state.log) else []

        req = AppendEntriesRequest(
            term=self.state.current_term,
            leader_id=self.state.node_id,
            prev_log_index=prev_log_index,
            prev_log_term=prev_log_term,
            entries=entries,
            leader_commit=self.state.commit_index,
        )

        resp = await self._send_append_entries(peer, req)
        if resp is None:
            return

        if resp.term > self.state.current_term:
            self._step_down(resp.term)
            return

        if resp.success:
            self.state.next_index[peer] = resp.match_index + 1
            self.state.match_index[peer] = resp.match_index
        else:
            self.state.next_index[peer] = max(1, self.state.next_index[peer] - 1)

    def _advance_commit_index(self):
        for n in range(self.state.commit_index + 1, self.state.last_log_index() + 1):
            if self.state.get_log_term(n) != self.state.current_term:
                continue
            replicated = 1
            for peer in self.state.peers:
                if self.state.match_index.get(peer, 0) >= n:
                    replicated += 1
            if replicated >= self.state.majority:
                self.state.commit_index = n

    def _apply_committed(self):
        while self.state.last_applied < self.state.commit_index:
            self.state.last_applied += 1
            entry = self.state.get_log_entry(self.state.last_applied)
            if entry:
                result = self.sm.apply(entry.command)
                pending = self._pending.pop(entry.index, None)
                if pending and not pending.future.done():
                    pending.future.set_result(result)
