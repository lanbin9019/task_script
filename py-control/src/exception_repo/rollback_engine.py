import json
import logging
from dataclasses import dataclass
from typing import Optional

import networkx as nx

from .call_chain import CallChainTracer

logger = logging.getLogger(__name__)


@dataclass
class RollbackStep:
    order: int
    service_id: str
    compensating_action: str
    payload: bytes


@dataclass
class RollbackPlan:
    transaction_id: str
    steps: list[RollbackStep]


COMPENSATION_MAP = {
    "create": "delete",
    "insert": "delete",
    "update": "restore_previous",
    "delete": "recreate",
    "transfer": "reverse_transfer",
    "debit": "credit",
    "credit": "debit",
    "publish": "retract",
    "send": "cancel",
    "allocate": "deallocate",
}


class RollbackEngine:
    def __init__(self, tracer: CallChainTracer):
        self.tracer = tracer
        self._rollback_history: list[RollbackPlan] = []

    def compute_rollback_plan(self, txn_id: str) -> Optional[RollbackPlan]:
        G = self.tracer.get_chain(txn_id)
        if not G:
            logger.warning(f"No call chain found for transaction {txn_id}")
            return None

        completed = [
            n for n, d in G.nodes(data=True)
            if d.get("data") and d["data"].status == "success"
        ]

        if not completed:
            return RollbackPlan(transaction_id=txn_id, steps=[])

        sub = G.subgraph(completed).copy()

        try:
            topo_order = list(nx.topological_sort(sub))
        except nx.NetworkXUnfeasible:
            logger.error(f"Cycle detected in call chain for txn {txn_id}, using DFS order")
            topo_order = list(nx.dfs_postorder_nodes(sub))

        rollback_order = list(reversed(topo_order))

        steps = []
        for i, service_id in enumerate(rollback_order):
            node_data = G.nodes[service_id].get("data")
            if not node_data:
                continue

            compensating = self._get_compensation(node_data.operation)
            payload = self._build_compensation_payload(node_data)

            steps.append(RollbackStep(
                order=i,
                service_id=service_id,
                compensating_action=compensating,
                payload=payload,
            ))

        plan = RollbackPlan(transaction_id=txn_id, steps=steps)
        self._rollback_history.append(plan)

        if len(self._rollback_history) > 1000:
            self._rollback_history = self._rollback_history[-500:]

        return plan

    def _get_compensation(self, operation: str) -> str:
        op_lower = operation.lower()
        for key, comp in COMPENSATION_MAP.items():
            if key in op_lower:
                return comp
        return "compensate"

    def _build_compensation_payload(self, node_data) -> bytes:
        payload = {
            "original_service": node_data.service_id,
            "original_operation": node_data.operation,
            "original_start_time": node_data.start_time_ns,
            "original_end_time": node_data.end_time_ns,
        }
        return json.dumps(payload).encode()

    def get_history(self) -> list[RollbackPlan]:
        return self._rollback_history.copy()
