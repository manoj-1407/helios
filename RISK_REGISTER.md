# risk register

Risks are categorized as **technical**, **operational**, or **strategic**. Each entry has: description, likelihood (L/M/H), impact (L/M/H), current mitigation, and residual exposure.

---

## technical risks

### T1 — Raft log unbounded growth
**What**: if TakeSnapshot is never called (or snapshot serialization fails repeatedly), the raft log on disk grows indefinitely. a node restarting after a long run replays the entire log on startup.
**Likelihood**: M (expected in long-running deployments, unlikely in short demo runs)
**Impact**: H (unbounded disk usage; slow restarts; follower catch-up from index 0 instead of a snapshot)
**Mitigation**: TakeSnapshot and LoadSnapshot are implemented and tested. the main gap is that nothing calls TakeSnapshot automatically on a schedule — it is currently the operator's responsibility.
**Residual**: automatic snapshot trigger (e.g. every 10,000 entries) is not implemented. tracked in `What's next` section of README.

---

### T2 — Compaction during active SSTable readers (TOCTOU race)
**What**: if CompactionManager retires an SSTable between a reader calling mayContainRange() and that reader opening the file, the reader would get NoSuchFileException.
**Likelihood**: L (reference counting mitigates this; the race window is now only possible if retain() is called after release() — which throws)
**Impact**: M (read failure, not data loss)
**Mitigation**: SSTable reference counting (retain/release) is implemented and tested in SSTableTest.java (7 test cases including concurrent reader stress test). CompactionManager now calls release() instead of Files.deleteIfExists(). file is not deleted until all readers have called release().
**Residual**: a NoSuchFileException guard remains as belt-and-suspenders in lookupTolerant(). under correct operation it should never fire.

---

### T3 — Single Raft leader is a write bottleneck
**What**: all writes must go through the Raft leader. followers can serve reads but not writes. a single leader on commodity hardware limits write throughput to ~50-100k ops/sec at 128B values.
**Likelihood**: H (this is structural, not a bug)
**Impact**: M (acceptable for research/demo scale; not acceptable for production scale)
**Mitigation**: none — this is an architectural characteristic of single-group Raft, not a bug to fix.
**Residual**: multi-Raft-group sharding (the approach TiKV uses) would remove this ceiling. not planned for current scope.

---

### T4 — JVM startup latency on node restart
**What**: helios-kv runs as a separate JVM process. on restart, the Go raft node waits up to 60 × 500ms = 30 seconds for the JVM health check to pass. if the JVM crashes repeatedly, the raft node stalls indefinitely.
**Likelihood**: M (JVM crash unlikely in normal operation; common in OOM or bad configuration)
**Impact**: M (node unavailable until JVM recovers; cluster continues with n-1 nodes if n ≥ 3)
**Mitigation**: health check retry loop in cmd/helios/main.go. 3-node cluster tolerates one node being unavailable.
**Residual**: no automatic JVM process restart (supervisor/systemd integration not built). no crash dump capture.

---

### T5 — WAL grows until flush
**What**: WAL entries accumulate on disk until a memtable flush. if the process is killed between writes (before flush), recovery replays all WAL entries — O(memtable_max_bytes) worth of replay. with default 4MiB memtables this is fast; with large memtables it is slow.
**Likelihood**: H (this is normal behavior; every LSM-tree WAL works this way)
**Impact**: L (slow restart in the worst case, not data loss — the WAL is precisely the durability guarantee)
**Mitigation**: RecoveryManager replays WAL on startup. WAL files older than the last flush are cleaned up. crash recovery is tested in WALTest (testTornTrailingRecordStopsCleanlyInsteadOfThrowing).
**Residual**: none — this is intended behavior.

---

### T6 — eBPF kprobe availability is WSL2-dependent
**What**: the eBPF component's kprobe tier (sys_write, sys_fsync kernel tracing) may not load on WSL2 kernels without CONFIG_KPROBES. the feasibility test in the sandbox confirmed kprobes failed; uprobes succeeded.
**Likelihood**: H (most WSL2 kernels disable kprobes; native Linux does not)
**Impact**: M (kprobe tier is unavailable; uprobe tier still works; kernel-level I/O attribution is missing)
**Mitigation**: ebpf component is structured as two tiers. tier 1 (uprobes) confirmed working. tier 2 (kprobes) gated on a kernel-config check at startup.
**Residual**: tier 2 is effectively disabled on WSL2. running on native Linux or a VM with CONFIG_KPROBES restores full capability.

---

### T7 — No Raft membership changes (fixed cluster size)
**What**: adding or removing nodes requires stopping and restarting the entire cluster with a new peer list. joint consensus (the standard Raft approach to safe membership changes) is not implemented.
**Likelihood**: H (any production deployment would need this)
**Impact**: H (cluster cannot scale horizontally without downtime)
**Mitigation**: none — explicitly documented as a known gap in raft/README.md.
**Residual**: tracked as a future enhancement. the raft package is structured to allow adding this without touching the core election/replication logic.

---

## operational risks

### O1 — No auth on Raft RPC layer
**What**: node-to-node AppendEntries and RequestVote RPCs over ChannelTransport are unauthenticated. in the in-process test transport this is irrelevant; in a real network deployment, any process that can reach the raft port can inject log entries.
**Likelihood**: L (not exposed to internet in demo setup)
**Impact**: H (in a real deployment: attacker can propose arbitrary commands)
**Mitigation**: -auth flag covers RESP clients. dashboard runs behind a port the user controls. Raft RPC auth is documented in SECURITY.md as a known limitation.
**Residual**: mutual TLS on the Raft RPC layer is the standard fix (what CockroachDB and etcd use). not implemented.

---

### O2 — Dashboard has no authentication
**What**: the dashboard at :8081 and the /metrics endpoint are unauthenticated HTTP. anyone who can reach the port can read cluster state and Prometheus metrics.
**Likelihood**: M (depends on deployment environment)
**Impact**: L (read-only information leakage, not write access)
**Mitigation**: documented in SECURITY.md. users should firewall the dashboard port or run it behind a reverse proxy.
**Residual**: no built-in auth planned for dashboard.

---

### O3 — bench/results/thesis.json is generated data, not committed output
**What**: thesis.json is committed in the repo but represents a single benchmark run on specific hardware (Dell Latitude 7490, WSL2, 200-key workload). results on different hardware will differ.
**Likelihood**: H (every new run produces different numbers)
**Impact**: L (numbers are illustrative, not guarantees; deviations are documented in bench/results/README.md)
**Mitigation**: bench/results/README.md documents observed deviations and their root causes honestly. the benchmark is reproducible with `go run ./cmd/bench`.
**Residual**: committed numbers will diverge from new runs. expected and documented.

---

## strategic risks

### S1 — Research prototype vs. production system
**What**: Helios is research-grade. it has no production deployments, no independent performance validation, no security audit, no long-running stability test beyond the chaos harness.
**Likelihood**: H (this is the current state, not a risk to avoid)
**Impact**: H (enterprises will not adopt it in production without these)
**Mitigation**: POSITIONING.md frames this honestly. the README's "Known limitations" section lists gaps explicitly.
**Residual**: production readiness requires 12-18 months of hardening work. the research contribution (replication-aware compaction) is the current deliverable, not a production-ready distributed database.

---

### S2 — CNCF submission requires a production adopter
**What**: CNCF Sandbox projects typically show at least one production or pilot deployment. Helios has none.
**Likelihood**: H (early-stage project)
**Impact**: M (CNCF submission not viable in current state)
**Mitigation**: path is to build community around the RESP compatibility angle (every Redis user is a potential evaluator), collect early adopters, then apply.
**Residual**: 1-2 year horizon, not current.

---

### S3 — JVM dependency increases operational complexity
**What**: running helios requires both a Go binary and a JVM 21 process. operators accustomed to single-binary Go tools (etcd, Consul) face additional operational burden.
**Likelihood**: H (this is structural)
**Impact**: M (adoption barrier for Go-native shops)
**Mitigation**: cmd/helios/main.go launches the JVM subprocess automatically. operator only starts one binary. the JVM jar is bundled in the repo (helios-kv/helios-kv.jar).
**Residual**: the dependency is real but mitigated. a future native rewrite of helios-kv in Go or Rust would remove it entirely.
