import time
from dataclasses import dataclass, field
from typing import Optional

import networkx as nx


@dataclass
class CallChainNode:
    service_id: str
    operation: str
    start_time_ns: int
    end_time_ns: int
    status: str  # "success", "failed", "pending"
    dependencies: list[str] = field(default_factory=list)


class CallChainTracer:
    def __init__(self):
        self.chains: dict[str, nx.DiGraph] = {}
        self._max_chains = 10000

    def record_event(self, txn_id: str, node: CallChainNode):
        if txn_id not in self.chains:
            if len(self.chains) >= self._max_chains:
                self._evict_oldest()
            self.chains[txn_id] = nx.DiGraph()

        G = self.chains[txn_id]
        G.add_node(node.service_id, data=node)
        for dep in node.dependencies:
            G.add_edge(dep, node.service_id)

    def get_chain(self, txn_id: str) -> Optional[nx.DiGraph]:
        return self.chains.get(txn_id)

    def get_failure_path(self, txn_id: str) -> list[str]:
        G = self.chains.get(txn_id)
        if not G:
            return []

        failed = [n for n, d in G.nodes(data=True)
                  if d.get("data") and d["data"].status == "failed"]
        if not failed:
            return []

        roots = [n for n in G.nodes() if G.in_degree(n) == 0]
        shortest_path = []
        for root in roots:
            for target in failed:
                try:
                    path = nx.shortest_path(G, root, target)
                    if not shortest_path or len(path) < len(shortest_path):
                        shortest_path = path
                except nx.NetworkXNoPath:
                    continue

        return shortest_path

    def detect_cascading_failure(self, txn_id: str) -> list[str]:
        G = self.chains.get(txn_id)
        if not G:
            return []

        failed = [n for n, d in G.nodes(data=True)
                  if d.get("data") and d["data"].status == "failed"]

        affected = set()
        for f in failed:
            affected.add(f)
            affected.update(nx.descendants(G, f))

        return list(affected)

    def get_completed_nodes(self, txn_id: str) -> list[str]:
        G = self.chains.get(txn_id)
        if not G:
            return []

        return [n for n, d in G.nodes(data=True)
                if d.get("data") and d["data"].status == "success"]

    def remove_chain(self, txn_id: str):
        self.chains.pop(txn_id, None)

    def _evict_oldest(self):
        if not self.chains:
            return
        oldest_id = next(iter(self.chains))
        del self.chains[oldest_id]
