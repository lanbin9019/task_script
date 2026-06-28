from abc import ABC, abstractmethod


class StateMachine(ABC):
    @abstractmethod
    def apply(self, command: bytes) -> bytes:
        """Apply a committed log entry and return result."""
        ...

    @abstractmethod
    def snapshot(self) -> bytes:
        """Create a snapshot for log compaction."""
        ...

    @abstractmethod
    def restore(self, snapshot: bytes):
        """Restore from snapshot."""
        ...
