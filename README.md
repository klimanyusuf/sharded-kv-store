# sharded-kv-store

A replicated, sharded key-value store, with the core distributed-systems mechanics implemented and tested: consistent hashing with virtual nodes, N-way replication, tunable quorums (N, W, R), read repair, and rebalancing when membership changes.

## Why it exists

Most engineers use a distributed database without knowing what it does when a node dies in the middle of a write. This project implements the answers in code: which writes succeed, which reads are fresh, and how data moves when the cluster changes.

## Mechanics

- **Sharding:** keys map to a 2^64 ring. Each physical node has 128 virtual points, so load stays even (tested within 20 percent).
- **Replication:** each key lives on the next N distinct nodes clockwise.
- **Quorums:** a write succeeds after W acknowledgements. A read collects R replies and returns the highest version. W + R > N ensures a read overlaps the latest write.
- **Read repair:** a read rewrites stale or missing replicas with the newest version.
- **Rebalancing:** adding or removing a node moves only the keys whose owners changed (about 1/N of the primaries). Stale copies are deleted.

## Run

```bash
pip install -r requirements.txt
pytest -q
```

## Tests cover

- Even key distribution and distinct replicas
- Minimal key movement when a node joins
- Quorum validation (W + R > N)
- Reads and writes that survive one node down
- A write that fails when quorum is lost
- Read repair of stale replicas
- Data integrity through add and remove of nodes

## Limits (deliberate)

- **Simulated, in-process nodes.** There is no network, so partitions and latency are not modeled. Jepsen-style fault injection is the next step.
- **Single coordinator counter for versions.** Real systems need hybrid logical clocks or vector clocks, because a coordinator can fail and concurrent writers can conflict.
- **Last-writer-wins only.** Conflicts are resolved by version, which can silently drop a concurrent write.
- **No hinted handoff or anti-entropy.** A node that was down during a write only gets data again through read repair or rebalancing, not a background sync.
- **Rebalance is synchronous.** A real system moves data in the background and throttles it.
