"""Consistent hash ring with virtual nodes. Places each key on N distinct physical nodes."""
from __future__ import annotations

import bisect
import hashlib


def _h(s: str) -> int:
    return int.from_bytes(hashlib.sha256(s.encode("utf-8")).digest()[:8], "big")


class HashRing:
    def __init__(self, nodes: list[str] | None = None, vnodes: int = 128) -> None:
        self.vnodes = vnodes
        self._points: list[int] = []
        self._owner: dict[int, str] = {}
        self._nodes: set[str] = set()
        for n in nodes or []:
            self.add(n)

    @property
    def nodes(self) -> list[str]:
        return sorted(self._nodes)

    def add(self, node: str) -> None:
        if node in self._nodes:
            return
        self._nodes.add(node)
        for i in range(self.vnodes):
            p = _h(f"{node}#{i}")
            self._owner[p] = node
            bisect.insort(self._points, p)

    def remove(self, node: str) -> None:
        if node not in self._nodes:
            return
        self._nodes.discard(node)
        for i in range(self.vnodes):
            p = _h(f"{node}#{i}")
            self._owner.pop(p, None)
            idx = bisect.bisect_left(self._points, p)
            if idx < len(self._points) and self._points[idx] == p:
                del self._points[idx]

    def preference_list(self, key: str, n: int) -> list[str]:
        """Walk clockwise from the key's position; collect n distinct physical nodes."""
        if len(self._nodes) < n:
            raise ValueError(f"need {n} nodes, have {len(self._nodes)}")
        start = bisect.bisect(self._points, _h(key))
        chosen: list[str] = []
        for i in range(len(self._points)):
            owner = self._owner[self._points[(start + i) % len(self._points)]]
            if owner not in chosen:
                chosen.append(owner)
                if len(chosen) == n:
                    break
        return chosen
