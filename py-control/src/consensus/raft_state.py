import enum
import time
import random
from dataclasses import dataclass, field
from typing import Optional


class RaftRole(enum.Enum):
    FOLLOWER = "follower"
    CANDIDATE = "candidate"
    LEADER = "leader"


@dataclass
class LogEntry:
    term: int
    index: int
    command: bytes


@dataclass
class RaftState:
    node_id: str
    peers: list[str]
    role: RaftRole = RaftRole.FOLLOWER
    current_term: int = 0
    voted_for: Optional[str] = None
    log: list[LogEntry] = field(default_factory=list)
    commit_index: int = 0
    last_applied: int = 0
    next_index: dict[str, int] = field(default_factory=dict)
    match_index: dict[str, int] = field(default_factory=dict)
    leader_id: Optional[str] = None
    last_heartbeat: float = field(default_factory=time.time)
    election_timeout_ms: float = field(default_factory=lambda: random.uniform(150, 300))

    def reset_election_timer(self):
        self.last_heartbeat = time.time()
        self.election_timeout_ms = random.uniform(150, 300)

    def election_timed_out(self) -> bool:
        elapsed_ms = (time.time() - self.last_heartbeat) * 1000
        return elapsed_ms >= self.election_timeout_ms

    def last_log_index(self) -> int:
        if self.log:
            return self.log[-1].index
        return 0

    def last_log_term(self) -> int:
        if self.log:
            return self.log[-1].term
        return 0

    def get_log_entry(self, index: int) -> Optional[LogEntry]:
        if index <= 0 or index > len(self.log):
            return None
        return self.log[index - 1]

    def get_log_term(self, index: int) -> int:
        entry = self.get_log_entry(index)
        return entry.term if entry else 0

    @property
    def majority(self) -> int:
        return (len(self.peers) + 1) // 2 + 1
