import logging
import time
from collections import defaultdict
from dataclasses import dataclass, field

logger = logging.getLogger(__name__)

CIRCUIT_BREAKER_THRESHOLD = 5
CIRCUIT_BREAKER_WINDOW_SEC = 60


@dataclass
class FaultRecord:
    signature: str
    error_type: str
    service_path: str
    timestamp: float
    transaction_id: str


@dataclass
class CircuitBreakerState:
    open: bool = False
    opened_at: float = 0.0
    failure_count: int = 0
    cooldown_sec: float = 30.0


class FaultPatternAnalyzer:
    def __init__(self):
        self.history: list[FaultRecord] = []
        self.pattern_counts: dict[str, list[float]] = defaultdict(list)
        self.circuit_breakers: dict[str, CircuitBreakerState] = {}
        self._max_history = 10000

    def analyze(self, transaction_id: str, error_type: str, service_path: str) -> dict:
        signature = self._compute_signature(error_type, service_path)
        now = time.time()

        record = FaultRecord(
            signature=signature,
            error_type=error_type,
            service_path=service_path,
            timestamp=now,
            transaction_id=transaction_id,
        )
        self.history.append(record)

        if len(self.history) > self._max_history:
            self.history = self.history[-self._max_history // 2:]

        timestamps = self.pattern_counts[signature]
        timestamps.append(now)

        cutoff = now - CIRCUIT_BREAKER_WINDOW_SEC
        self.pattern_counts[signature] = [t for t in timestamps if t > cutoff]

        result = {
            "signature": signature,
            "count_in_window": len(self.pattern_counts[signature]),
            "circuit_breaker_triggered": False,
        }

        if len(self.pattern_counts[signature]) >= CIRCUIT_BREAKER_THRESHOLD:
            self._trigger_circuit_breaker(signature)
            result["circuit_breaker_triggered"] = True
            logger.warning(
                f"Circuit breaker OPEN for pattern {signature} "
                f"({len(self.pattern_counts[signature])} failures in {CIRCUIT_BREAKER_WINDOW_SEC}s)"
            )

        return result

    def is_circuit_open(self, error_type: str, service_path: str) -> bool:
        signature = self._compute_signature(error_type, service_path)
        cb = self.circuit_breakers.get(signature)
        if not cb or not cb.open:
            return False

        if time.time() - cb.opened_at > cb.cooldown_sec:
            cb.open = False
            cb.failure_count = 0
            logger.info(f"Circuit breaker CLOSED for {signature} (cooldown expired)")
            return False

        return True

    def get_patterns(self) -> dict[str, int]:
        return {sig: len(ts) for sig, ts in self.pattern_counts.items()}

    def _compute_signature(self, error_type: str, service_path: str) -> str:
        return f"{error_type}::{service_path}"

    def _trigger_circuit_breaker(self, signature: str):
        cb = self.circuit_breakers.get(signature)
        if cb is None:
            cb = CircuitBreakerState()
            self.circuit_breakers[signature] = cb

        cb.open = True
        cb.opened_at = time.time()
        cb.failure_count += 1
        cb.cooldown_sec = min(30.0 * (2 ** (cb.failure_count - 1)), 300.0)
