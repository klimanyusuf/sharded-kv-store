import pytest

from kvstore.cluster import Cluster, NodeDown, QuorumNotMet, Versioned
from kvstore.ring import HashRing


def test_ring_spreads_keys_roughly_evenly():
    ring = HashRing(["a", "b", "c", "d"])
    counts = {n: 0 for n in ring.nodes}
    for i in range(8000):
        counts[ring.preference_list(f"k{i}", 1)[0]] += 1
    ideal = 8000 / 4
    assert all(abs(c - ideal) / ideal < 0.2 for c in counts.values()), counts


def test_preference_list_has_distinct_physical_nodes():
    ring = HashRing(["a", "b", "c", "d", "e"])
    for i in range(200):
        pl = ring.preference_list(f"k{i}", 3)
        assert len(pl) == len(set(pl)) == 3


def test_adding_a_node_moves_only_a_fraction_of_primaries():
    ring = HashRing(["a", "b", "c"])
    keys = [f"k{i}" for i in range(3000)]
    before = {k: ring.preference_list(k, 1)[0] for k in keys}
    ring.add("d")
    moved = sum(1 for k in keys if ring.preference_list(k, 1)[0] != before[k])
    assert moved < len(keys) * 0.4  # about 1/4 expected; modulo hashing would move ~3/4


def test_quorum_constraints_enforced():
    with pytest.raises(ValueError):
        Cluster(["a", "b", "c"], n=3, w=1, r=1)  # W + R must exceed N


def test_read_your_write_with_one_node_down():
    c = Cluster(["a", "b", "c", "d", "e"], n=3, w=2, r=2)
    c.put("user:1", "alice")
    down = c.ring.preference_list("user:1", 3)[0]
    c.nodes[down].up = False
    c.put("user:1", "alice-v2")  # W=2 still met
    assert c.get("user:1") == "alice-v2"


def test_write_fails_when_quorum_lost():
    c = Cluster(["a", "b", "c"], n=3, w=2, r=2)
    owners = c.ring.preference_list("x", 3)
    for name in owners[:2]:
        c.nodes[name].up = False
    with pytest.raises(QuorumNotMet):
        c.put("x", 1)


def test_stale_replica_is_repaired_on_read():
    c = Cluster(["a", "b", "c"], n=3, w=2, r=2)
    owners = c.ring.preference_list("k", 3)
    c.put("k", "old")
    stale = owners[0]
    c.nodes[stale].data["k"] = Versioned(0, "ancient")  # simulate a replica that missed updates
    c.put("k", "new")
    c.nodes[owners[1]].data["k"] = Versioned(0, "stale-too")
    assert c.get("k") == "new"
    assert c.nodes[owners[1]].data["k"].value == "new"  # read repair fixed it


def test_rebalance_after_adding_node_keeps_all_values_readable():
    c = Cluster(["a", "b", "c"], n=2, w=1, r=2)
    for i in range(300):
        c.put(f"item-{i}", i)
    moved = c.add_node("d")
    assert moved > 0
    assert all(c.get(f"item-{i}") == i for i in range(300))
    # Each key now lives exactly on its current owners, nowhere else.
    for i in range(300):
        owners = set(c.ring.preference_list(f"item-{i}", 2))
        holders = {n for n, node in c.nodes.items() if f"item-{i}" in node.data}
        assert holders == owners


def test_remove_node_preserves_data():
    c = Cluster(["a", "b", "c", "d"], n=3, w=2, r=2)
    for i in range(200):
        c.put(f"k{i}", i)
    c.remove_node("b")
    assert all(c.get(f"k{i}") == i for i in range(200))


def test_missing_key_returns_none():
    c = Cluster(["a", "b", "c"], n=3, w=2, r=2)
    assert c.get("nothing") is None
