"""Replicated, sharded key-value cluster with tunable quorums (N, W, R), read repair and rebalancing.

Simulated in-process: each Node is an object that can be marked down. The coordinator is a single
object, so versions come from one counter. A real system would use hybrid logical clocks or vector clocks.
"""
from __future__ import annotations

import itertools
from dataclasses import dataclass

from .ring import HashRing


class NodeDown(Exception):
    pass


class QuorumNotMet(Exception):
    pass


@dataclass
class Versioned:
    version: int
    value: object


class Node:
    def __init__(self, name: str) -> None:
        self.name = name
        self.up = True
        self.data: dict[str, Versioned] = {}

    def _check(self) -> None:
        if not self.up:
            raise NodeDown(self.name)

    def put(self, key: str, item: Versioned) -> None:
        self._check()
        cur = self.data.get(key)
        if cur is None or item.version > cur.version:  # last-writer-wins by version
            self.data[key] = item

    def get(self, key: str) -> Versioned | None:
        self._check()
        return self.data.get(key)

    def delete(self, key: str) -> None:
        self._check()
        self.data.pop(key, None)


class Cluster:
    def __init__(self, node_names: list[str], n: int = 3, w: int = 2, r: int = 2, vnodes: int = 128) -> None:
        if not (1 <= w <= n and 1 <= r <= n):
            raise ValueError("require 1 <= W, R <= N")
        if w + r <= n:
            raise ValueError("require W + R > N so reads see the latest write")
        self.n, self.w, self.r = n, w, r
        self.ring = HashRing(node_names, vnodes)
        self.nodes: dict[str, Node] = {name: Node(name) for name in node_names}
        self._versions = itertools.count(1)

    # ---- client API ----
    def put(self, key: str, value: object) -> int:
        version = next(self._versions)
        acks = 0
        for name in self.ring.preference_list(key, self.n):
            try:
                self.nodes[name].put(key, Versioned(version, value))
                acks += 1
            except NodeDown:
                continue
        if acks < self.w:
            raise QuorumNotMet(f"write acks {acks} < W={self.w}")
        return version

    def get(self, key: str) -> object | None:
        replies: list[tuple[str, Versioned | None]] = []
        for name in self.ring.preference_list(key, self.n):
            try:
                replies.append((name, self.nodes[name].get(key)))
            except NodeDown:
                continue
            if len(replies) == self.r:
                break
        if len(replies) < self.r:
            raise QuorumNotMet(f"read replies {len(replies)} < R={self.r}")
        newest = max((item for _, item in replies if item is not None), key=lambda i: i.version, default=None)
        if newest is None:
            return None
        self._read_repair(key, replies, newest)
        return newest.value

    def _read_repair(self, key: str, replies, newest: Versioned) -> None:
        for name, item in replies:
            if item is None or item.version < newest.version:
                try:
                    self.nodes[name].put(key, newest)
                except NodeDown:
                    pass

    # ---- membership ----
    def add_node(self, name: str) -> int:
        """Add a node and move keys whose preference list changed. Returns number of keys moved."""
        self.nodes[name] = Node(name)
        self.ring.add(name)
        return self.rebalance()

    def remove_node(self, name: str) -> int:
        self.ring.remove(name)
        moved = self.rebalance()
        self.nodes.pop(name, None)
        return moved

    def rebalance(self) -> int:
        keys = {k for node in self.nodes.values() if node.up for k in node.data}
        moved = 0
        for key in keys:
            owners = self.ring.preference_list(key, self.n)
            newest = self._newest_anywhere(key)
            for name in owners:
                cur = self.nodes[name].data.get(key)
                if cur is None or cur.version < newest.version:
                    self.nodes[name].put(key, newest)
                    moved += 1
            for name, node in self.nodes.items():
                if name not in owners and key in node.data:
                    node.delete(key)
        return moved

    def _newest_anywhere(self, key: str) -> Versioned:
        items = [n.data[key] for n in self.nodes.values() if n.up and key in n.data]
        return max(items, key=lambda i: i.version)
