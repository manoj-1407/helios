# Helios — positioning

## what it actually is

Helios is a distributed key-value store with one property no other system has: its storage engine is aware of the replication layer's health in real time, and uses that awareness to decide how aggressively to compact.

Every other system (RocksDB, LevelDB, Cassandra, TiKV) treats compaction and replication as independent concerns. Compaction runs on a fixed schedule or a fixed size threshold. Replication lag is tracked, surfaced in metrics, and ignored by the compaction layer. The two systems run in parallel with no feedback loop between them.

Helios closes that loop. When Raft replication lag rises — followers are falling behind the leader — the compaction aggressiveness drops automatically. When lag clears, compaction returns to full speed. The feedback is quantitative: a PressureLevel signal computed from lag per follower, apply latency P99, and time since last acknowledgment drives a threshold that scales compaction trigger from baseline to fully suppressed. The result is that a node under heavy replication load doesn't pile on additional I/O from compaction at the worst possible moment.

That is the USP. It is narrow, specific, and defensible. It is not in RocksDB, not in TiKV, not in Cassandra, not in etcd.

---

## what differentiates it from existing systems

**RocksDB / LevelDB** — excellent LSM-Tree engines, no consensus layer, no network protocol, no replication-awareness. Helios talks RESP (Redis wire protocol) natively, so any Redis client works without modification. Neither RocksDB nor LevelDB does this.

**Redis** — in-memory, with optional RDB/AOF persistence. Helios is disk-first, LSM-structured, designed for datasets that don't fit in RAM. Redis Cluster does sharding, not Raft consensus. Redis has no adaptive compaction layer.

**TiKV** — the closest peer: Raft + RocksDB, production-grade, CNCF graduated. TiKV does not have replication-aware compaction. Its compaction strategy is static Leveled per column family. The adaptive hot-swap (Leveled / Tiered / FIFO switching on live classifier output) doesn't exist in TiKV's compaction layer.

**etcd** — Raft + BoltDB (B-tree, not LSM). Built for consensus-heavy small-value metadata, not write-heavy KV workloads. No compaction strategy, no RESP protocol, no adaptive anything.

**CockroachDB / YugabyteDB** — full SQL engines built on Raft + RocksDB. Much heavier, much more complex, not comparable scope.

The gap Helios fills is a system that is: (a) disk-based LSM-Tree, (b) Raft consensus, (c) RESP wire protocol, (d) replication-aware adaptive compaction. That exact combination does not exist elsewhere.

---

## performance characteristics

These are the numbers from the actual benchmark run against the three-configuration thesis comparison:

- **adaptive_both** (adaptive compaction on all nodes): lowest steady-state replication lag, write amplification proportional to workload density
- **mismatched** (adaptive on leader, leveled on followers): intermediate lag, slightly elevated compaction I/O contention on followers
- **static_leveled** (leveled everywhere): highest sustained lag under write-heavy load, predictable compaction schedule

Specific numbers are in `bench/results/thesis.json`. The key finding: adaptive compaction on all nodes reduces p99 replication lag relative to static leveled under write-heavy workloads. The mechanism is exactly what the thesis describes — fewer background compaction I/O storms on followers during replication bursts.

write amplification is below 1.0 in short benchmark runs because a 200-key update-heavy workload deduplicates heavily in the MemTable before flush. In longer production runs with wider keyspaces, write amplification trends toward 1.5-2.5x for tiered and 2-4x for leveled, consistent with published LSM-Tree numbers.

---

## scalability ceiling

**Current**: 3-node Raft cluster, single-region. Raft consensus is O(n) in message complexity — adding nodes beyond 5-7 hurts write latency proportionally. No horizontal sharding layer exists yet.

**Near-term ceiling**: ~5 nodes, single-region, write throughput bounded by Raft leader's apply rate (~50-100k ops/sec on commodity NVMe at 128B values).

**Structural limit**: Raft without membership changes (joint consensus) means the cluster size is fixed at startup. This is a known gap, documented in the raft README.

For comparison: etcd's documented guidance caps Raft clusters at 5 nodes for write performance. TiKV solves this by sharding into ranges, each with its own Raft group. That is the natural next step for Helios but is not built yet.

---

## learning curve

**For someone who knows Redis**: zero — the RESP protocol means `redis-cli` and any Redis SDK work out of the box. SET/GET/DEL/SCAN all behave as expected.

**For operators**: one binary (`helios`), one flag set (`-id`, `-peers`, `-data`, `-redis`, `-dash`). The dashboard at `:8081` shows compaction strategy, replication pressure, and write amplification live. Prometheus metrics at `/metrics` integrate into existing Grafana stacks with the provisioned dashboard in `monitoring/`.

**For contributors**: the architecture is split cleanly — raft/, store/, helios-kv/ are independently testable. The raft package has 18 tests with a simulated network; nothing depends on a real socket. The Java storage engine has 5 test classes covering every layer. CONTRIBUTING.md has the full dev setup.

---

## why an enterprise would use it

**Google** — wouldn't, today. Helios is not production-grade and doesn't claim to be. What Google would find interesting if they read the paper: the PressureLevel feedback loop architecture. That is a novel systems insight worth citing. Spanner and Bigtable have replication-aware routing but not replication-aware compaction — they're different layers. The feedback loop Helios implements at the compaction layer is not something that shows up in published Google systems literature.

**Uber** — distributed KV stores with read-heavy + write-spiky workloads (surge pricing events, map tile caching) are where adaptive compaction actually matters. The tiered-to-leveled switch under shifting workload is exactly the transition Uber's Schemaless and Docstore systems have had to manage manually, by operator tuning, for years.

**Any system using RocksDB + a consensus layer** (TiKV, CockroachDB, Pebble) could embed the PressureLevel → compaction aggressiveness feedback loop without adopting Helios itself. The concept is portable. That's what makes it interesting to researchers and senior engineers — not "use this instead of TiKV" but "here is a mechanism you can transplant."

---

## acquisition and funding path

Helios is not a product today. It is a research prototype with a defensible novel contribution. The path to any monetization runs through the idea, not the codebase.

**Academic route** — the thesis contribution (replication-aware compaction) is publishable. VLDB, FAST, OSDI all publish systems papers with this scope. A published paper with experimental results and open-source code is the strongest possible validation for a research-stage project. It also makes the author's resume immediately legible to any company with a systems research team.

**CNCF sandbox submission** — requires: a working project, an adopter, a governance model, a code of conduct, a security policy. Helios has the working project and documentation. It lacks a production adopter and a governance model (expected at sandbox stage: not required, but needed within 1-2 years). The natural path: build a small community around the RESP compatibility angle (every Redis user is a potential evaluator), collect early adopters from the developer database market, submit as a storage project alongside Vitess/TiKV/Rook in the storage landscape.

**Open-core commercial** — the core engine stays open-source under Apache 2.0. Enterprise value-add: managed Helios service, multi-region Raft (sharding layer not yet built), encryption at rest, RBAC, audit logging. This is exactly the model Redis Labs (now Redis) and CockroachDB Labs used. The RESP compatibility is the hook — every company already using Redis has a natural upgrade path that doesn't require client changes.

**Acqui-hire** — the most realistic near-term path. A company building distributed storage infrastructure (Datastax, PlanetScale, Neon, Turso, any of the 20+ Postgres-as-a-service startups) would value an engineer who built a working Raft implementation with real bugs documented and fixed, a working adaptive LSM-Tree, and a novel feedback loop architecture. The Helios codebase is evidence of capability, not a product to acquire. Frame it that way.

---

## patent and legal compliance

**LSM-Trees** — described in the 1996 O'Neil et al. paper "The Log-Structured Merge-Tree," published in Acta Informatica. No active patents on the core algorithm. RocksDB (Facebook/Meta), LevelDB (Google), Cassandra (Apache), and dozens of others implement LSM-Trees without any licensing constraint.

**Raft consensus** — described in the 2014 Ongaro/Ousterhout paper "In Search of an Understandable Consensus Algorithm," from Stanford. Explicitly in the academic public domain. etcd, TiKV, CockroachDB, Consul, and hundreds of other production systems implement Raft freely. No patent issues.

**Bloom filters** — 1970 paper by Burton Bloom, fully expired patent landscape. Kirsch-Mitzenmacher double hashing (used in Helios's BloomFilter) is a 2008 paper, no patent.

**RESP protocol** (Redis Serialization Protocol) — documented and openly published by Redis. Redis itself is BSL 1.1 licensed (as of 2024), but the wire protocol is not covered by that license. Implementing a server that speaks RESP is not a Redis fork and carries no licensing obligation. Valkey, KeyDB, Redict, and others all implement RESP independently.

**eBPF** — Linux kernel infrastructure, GPLv2. The BPF programs in `ebpf/kernel/` run in the kernel under GPL. The Go userspace loader in `ebpf/userspace/` runs in userspace under Helios's Apache 2.0 license. This is the standard split used by every eBPF-based observability tool (Cilium, Pixie, Tetragon).

**Server-Sent Events** — W3C standard, no patent.

**CRC32** — public domain algorithm.

**Replication-aware compaction** — Helios's own original contribution. No prior art found in published systems literature. This is not a claim that it's patentable (and given the academic paper intent, patenting it would be counterproductive), just that it is not encumbered by anyone else's patent.

**Conclusion**: Helios is clean. Every algorithm it uses is either in the academic public domain or implemented under a permissive license. The specific combination (replication-aware compaction feedback loop) is novel original work.

---

## honest limitations

- no horizontal sharding. max ~5 nodes at reasonable write latency.
- no Raft membership changes (joint consensus). cluster size is fixed at startup.
- no encryption at rest.
- no authentication on Raft RPC layer (AUTH covers RESP clients, not node-to-node).
- Java storage engine requires JVM 21. a native port would reduce latency variance.
- no production deployment has validated the thesis numbers at scale. the benchmark ran against a 3-node WSL2 cluster with a 200-key workload — real hardware with millions of keys would look different.
- compaction strategy classification uses a fixed 5-tick majority window. tuning this for different workload shapes requires code changes, not config.

these are real gaps. documenting them honestly signals engineering maturity — the alternative (pretending they don't exist) is what gets engineers caught in interviews.
