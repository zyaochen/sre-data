#!/usr/bin/env python3
"""Reproducible arithmetic for DATA-23: Leaderless Replication, Quorum Illusions & Consistency Spectrum.

Covers five models cited in book/23-leaderless-quorum-consistency.md:
  1. PBS (Probabilistically Bounded Staleness, Bailis et al. PVLDB 2012) closed-form
     k-staleness + deterministic Monte Carlo t-visibility & latency tail under N=3
     (strict quorum, partial quorum, sloppy quorum with 1 fallback node, and cross-DC).
  2. Anti-entropy Merkle Tree leaf-bucket streaming amplification (depth d=10..20)
     and tombstone read-scan amplification (0..100,000 tombstones).
  3. Secondary index Scatter-Gather tail-latency amplification (P=1..512 shards)
     and virtual-node (num_tokens=1,4,8,16,256) dual-node outage unavailability
     probability (closed-form + exact ring simulation).
  4. Consistency spectrum latency & single-key serialized throughput ceiling across
     local (1.5 ms RTT) and 3-region WAN (35 ms quorum RTT): LOCAL_ONE, LOCAL_QUORUM
     (causal/session), EACH_QUORUM, Raft linearizable, ScyllaDB 3-RTT LWT, Cassandra
     4-RTT LWT.
  5. Illustrative 48-node leaderless cluster incident scenario (num_tokens=256 vs 4,
     4-minute cross-rack jitter, missed repair > gc_grace_seconds, 35,000 tombstones,
     48-shard local 2i Scatter-Gather).

Standard library only. Run directly:
  python3 calc/23.py
  python3 calc/23.py --selftest
"""

from __future__ import annotations

import json
import math
import random
import sys
from typing import Dict, List, Tuple


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------


def lognormal_params(median: float, p99: float) -> Tuple[float, float]:
    """Return (mu, sigma) of log-normal with given median and 99th percentile."""
    z99 = 2.3263478740408408
    mu = math.log(median)
    sigma = (math.log(p99) - mu) / z99
    return mu, sigma


def lognormal_cdf(x: float, mu: float, sigma: float) -> float:
    if x <= 0.0:
        return 0.0
    z = (math.log(x) - mu) / (sigma * math.sqrt(2.0))
    return 0.5 * (1.0 + math.erf(z))


def lognormal_quantile(q: float, mu: float, sigma: float) -> float:
    """Invert log-normal CDF via bisection (stdlib-only, accurate to 1e-9)."""
    lo, hi = 1e-6, math.exp(mu + 10.0 * sigma)
    for _ in range(80):
        mid = 0.5 * (lo + hi)
        if lognormal_cdf(mid, mu, sigma) < q:
            lo = mid
        else:
            hi = mid
    return 0.5 * (lo + hi)


def quantile_sorted(arr: List[float], q: float) -> float:
    idx = min(len(arr) - 1, max(0, int(math.ceil(q * len(arr))) - 1))
    return arr[idx]


# ---------------------------------------------------------------------------
# Model 1: PBS k-staleness, t-visibility & Quorum Latency Distribution
# ---------------------------------------------------------------------------


def pbs_k_staleness(n: int, w: int, r: int, k: int = 1) -> float:
    """Exact PBS k-staleness probability (Bailis et al., PVLDB 2012, Eq. 2, extending Eq. 1)."""
    if w + r > n:
        return 0.0
    non_overlap = math.comb(n - w, r) / math.comb(n, r)
    return non_overlap**k


def model1_pbs_quorum(trials: int = 50000, seed: int = 42) -> Dict[str, object]:
    """Compute PBS k-staleness, sloppy-quorum intersection loss, and WARS t-visibility.

    Single-DC local hop latency per replica (SSD-backed NVMe node):
      - Write propagation + local commitlog fsync: log-normal median=2.0 ms, p99=12.0 ms
      - Ack return: log-normal median=0.6 ms, p99=3.0 ms
      - Read request + replica read + response: log-normal median=1.8 ms, p99=10.0 ms
    Cross-DC secondary region RTT: 35.0 ms (jitter log-normal median=35.0, p99=48.0).
    """
    n = 3
    k_table = []
    for label, w, r in [
        ("ONE / ONE (W=1, R=1)", 1, 1),
        ("QUORUM / ONE (W=2, R=1)", 2, 1),
        ("ONE / QUORUM (W=1, R=2)", 1, 2),
        ("QUORUM / QUORUM (W=2, R=2)", 2, 2),
        ("ALL / ONE (W=3, R=1)", 3, 1),
    ]:
        k_table.append(
            {
                "config": label,
                "w": w,
                "r": r,
                "k1_pct": 100.0 * pbs_k_staleness(n, w, r, 1),
                "k2_pct": 100.0 * pbs_k_staleness(n, w, r, 2),
                "k3_pct": 100.0 * pbs_k_staleness(n, w, r, 3),
            }
        )

    # Sloppy quorum analysis: N=3 primary replicas {P1, P2, P3}.
    # Suppose P3 is unreachable by writer coordinator, so writer uses fallback node H1
    # to satisfy W=2 -> writes land on {P1, H1} (only 1 primary replica P1 has the new value!).
    # A reader with R=2 reading from primary replicas {P1, P2, P3}:
    #   - If reader sees all 3 primaries healthy (asymmetric partition), reader picks 2 of 3:
    #     probability of missing P1 is C(2,2)/C(3,2) = 1/3 = 33.33%.
    #   - If writer missed BOTH P2 and P3 (writes land on {H1, H2} with W=2 sloppy),
    #     primary reader misses new value with probability 100.00%.
    sloppy_1_hint_miss_pct = 100.0 * (math.comb(2, 2) / math.comb(3, 2))
    sloppy_2_hint_miss_pct = 100.0

    # WARS Monte Carlo for t-visibility and latency tail
    rng = random.Random(seed)
    mu_w, sig_w = lognormal_params(2.0, 12.0)
    mu_a, sig_a = lognormal_params(0.6, 3.0)
    mu_r, sig_r = lognormal_params(1.8, 10.0)
    mu_wan, sig_wan = lognormal_params(35.0, 48.0)

    t_points = [0.0, 2.0, 5.0, 10.0, 20.0, 50.0]

    def sim_config(
        w: int, r: int, wan_write: bool = False, sloppy_hints: int = 0
    ) -> Dict[str, object]:
        write_lats = []
        read_lats = []
        vis_counts = {t: 0 for t in t_points}
        for _ in range(trials):
            # Each of N=3 local primary replicas receives write at w_i and acks at w_i + a_i.
            # If sloppy_hints > 0, that many primary replicas are unreachable during the write
            # (w_arr = inf until hinted handoff delivers later) and replaced by fallback nodes
            # that ack at local speed so the writer still achieves W=w!
            w_arr = [rng.lognormvariate(mu_w, sig_w) for _ in range(n)]
            a_arr = [w_arr[i] + rng.lognormvariate(mu_a, sig_a) for i in range(n)]
            if sloppy_hints > 0:
                # Primary replica(s) at tail of list miss the live write; hint nodes ack instead
                hint_acks = [
                    rng.lognormvariate(mu_w, sig_w) + rng.lognormvariate(mu_a, sig_a)
                    for _ in range(sloppy_hints)
                ]
                eff_acks = a_arr[: n - sloppy_hints] + hint_acks
                for idx in range(n - sloppy_hints, n):
                    w_arr[idx] = float("inf")
                ack_order = sorted(eff_acks)
            else:
                ack_order = sorted(a_arr)
            t_commit = ack_order[w - 1]
            if wan_write:
                # EACH_QUORUM: must also wait for 2 of 3 remote DC replicas
                rem = [
                    rng.lognormvariate(mu_wan, sig_wan) + rng.lognormvariate(mu_w, sig_w)
                    for _ in range(n)
                ]
                rem.sort()
                t_commit_total = max(t_commit, rem[1])
            else:
                t_commit_total = t_commit
            write_lats.append(t_commit_total)

            # Read sent at t_commit + t_offset; fastest R primary replicas respond
            r_hop = [rng.lognormvariate(mu_r, sig_r) for _ in range(n)]
            r_order = sorted(range(n), key=lambda i: r_hop[i])
            chosen_r = r_order[:r]
            read_lats.append(r_hop[chosen_r[-1]])

            # A chosen replica i observes the write if write arrived at i before read arrived at i
            for t_off in t_points:
                seen = any(w_arr[i] <= t_commit + t_off + 0.5 * r_hop[i] for i in chosen_r)
                if seen:
                    vis_counts[t_off] += 1

        write_lats.sort()
        read_lats.sort()
        return {
            "w": w,
            "r": r,
            "write_p50_ms": quantile_sorted(write_lats, 0.50),
            "write_p99_ms": quantile_sorted(write_lats, 0.99),
            "read_p50_ms": quantile_sorted(read_lats, 0.50),
            "read_p99_ms": quantile_sorted(read_lats, 0.99),
            "stale_pct_by_t": {
                t: 100.0 * (1.0 - vis_counts[t] / trials) for t in t_points
            },
        }

    sim_results = {
        "LOCAL_ONE (W=1, R=1)": sim_config(1, 1),
        "LOCAL_QUORUM_W / LOCAL_ONE_R (W=2, R=1)": sim_config(2, 1),
        "LOCAL_QUORUM (W=2, R=2, Strict)": sim_config(2, 2),
        "LOCAL_QUORUM (W=2, R=2, Sloppy 1-Hint)": sim_config(2, 2, sloppy_hints=1),
        "EACH_QUORUM / LOCAL_QUORUM (2-DC)": sim_config(2, 2, wan_write=True),
        "ALL / LOCAL_ONE (W=3, R=1)": sim_config(3, 1),
    }

    # Concurrent read-during-write (non-atomic visibility violating linearizability):
    # Write lands on replica 0 at t=1.5ms, replica 1 at t=6.0ms, replica 2 at t=11.0ms.
    # Reader A (W=2, R=2) reads at t=3.0ms from {0, 1} -> sees NEW value (from replica 0).
    # Reader B (W=2, R=2) starts AFTER Reader A finishes at t=4.0ms, reads from {1, 2} -> sees OLD value!
    # Probability that two consecutive R=2 reads during a 1-of-3 propagated window see NEW then OLD:
    # P(R1 hits replica 0) = 2/3, P(R2 misses replica 0) = 1/3 -> joint = 2/9 = 22.22% (when 1 replica updated and no blocking read repair).
    concurrent_lin_violation_pct = 100.0 * (2.0 / 3.0) * (1.0 / 3.0)

    return {
        "k_staleness": k_table,
        "sloppy_1_hint_miss_pct": sloppy_1_hint_miss_pct,
        "sloppy_2_hint_miss_pct": sloppy_2_hint_miss_pct,
        "concurrent_lin_violation_pct": concurrent_lin_violation_pct,
        "sim": sim_results,
    }


# ---------------------------------------------------------------------------
# Model 2: Merkle Tree Leaf-Bucket Amplification & Tombstone Scan Amplification
# ---------------------------------------------------------------------------


def model2_merkle_and_tombstones() -> Dict[str, object]:
    """Compute Merkle tree streaming amplification and tombstone scan degradation."""
    range_gib = 64.0
    range_kib = range_gib * 1024.0 * 1024.0  # 67,108,864 KiB
    key_kib = 1.0
    node_bytes = 64  # hash (32 B) + tree node overhead (32 B)
    k_diff = 10000  # 10,000 diverged 1 KiB keys = 10 MiB true delta

    merkle_rows = []
    for d in [10, 12, 15, 18, 20]:
        leaves = 1 << d
        leaf_kib = range_kib / leaves
        leaf_mib = leaf_kib / 1024.0
        single_key_amp = leaf_kib / key_kib
        # Expected fraction of leaves dirtied by k_diff random diverged keys
        dirty_frac = 1.0 - (1.0 - 1.0 / leaves) ** k_diff
        stream_gib = range_gib * dirty_frac
        true_delta_mib = (k_diff * key_kib) / 1024.0
        multi_key_amp = (stream_gib * 1024.0) / true_delta_mib
        # Total nodes in full binary tree of depth d is 2^(d+1) - 1
        tree_ram_mib = ((2 * leaves - 1) * node_bytes) / (1024.0 * 1024.0)
        merkle_rows.append(
            {
                "depth": d,
                "leaves": leaves,
                "leaf_mib": leaf_mib,
                "single_key_amp": single_key_amp,
                "dirty_pct_10k": 100.0 * dirty_frac,
                "stream_gib_10k": stream_gib,
                "multi_key_amp_10k": multi_key_amp,
                "tree_ram_mib": tree_ram_mib,
            }
        )

    # Tombstone scan amplification model:
    # Partition holds 100 live rows + T tombstones.
    # Base read latency = 1.2 ms; each scanned tombstone adds 0.0025 ms (2.5 us) CPU/SSTable merge cost
    # and ~128 B transient heap allocation.
    live_rows = 100
    base_ms = 1.2
    per_tomb_ms = 0.0025
    per_tomb_bytes = 128
    tomb_rows = []
    for t in [0, 1000, 10000, 35000, 50000, 100000]:
        scan_amp = (live_rows + t) / live_rows
        lat_ms = base_ms + t * per_tomb_ms
        heap_mib = (t * per_tomb_bytes) / (1024.0 * 1024.0)
        status = (
            "healthy"
            if t < 1000
            else (
                "warn_threshold"
                if t == 1000
                else ("degraded" if t < 100000 else "abort_exception")
            )
        )
        tomb_rows.append(
            {
                "tombstones": t,
                "scan_amp": scan_amp,
                "read_lat_ms": lat_ms,
                "heap_mib": heap_mib,
                "status": status,
            }
        )

    return {"merkle": merkle_rows, "tombstones": tomb_rows}


# ---------------------------------------------------------------------------
# Model 3: Scatter-Gather Tail Amplification & Vnodes Dual-Node Outage Risk
# ---------------------------------------------------------------------------


def model3_scatter_and_vnodes(sim_rings: int = 2000, seed: int = 2026) -> Dict[str, object]:
    """Compute Scatter-Gather tail amplification and vnodes dual-node outage probability."""
    # Single-shard latency: log-normal with median=2.0 ms, p99=15.0 ms
    mu_s, sig_s = lognormal_params(2.0, 15.0)
    single_p99 = 15.0
    p_slow_single = 1.0 - lognormal_cdf(single_p99, mu_s, sig_s)  # 0.01 exactly

    scatter_rows = []
    for p in [1, 8, 32, 48, 128, 512]:
        # P(max(L_1..L_P) > 15 ms) = 1 - (1 - 0.01)^P
        prob_gt_15 = 1.0 - (1.0 - p_slow_single) ** p
        # Exact quantile of max of P i.i.d. draws: F_max(x) = F(x)^P = q => F(x) = q^(1/P)
        p50_ms = lognormal_quantile(0.50 ** (1.0 / p), mu_s, sig_s)
        p99_ms = lognormal_quantile(0.99 ** (1.0 / p), mu_s, sig_s)
        scatter_rows.append(
            {
                "shards": p,
                "prob_gt_single_p99_pct": 100.0 * prob_gt_15,
                "p50_ms": p50_ms,
                "p99_ms": p99_ms,
                "p99_amp": p99_ms / single_p99,
            }
        )

    # Vnodes dual-node outage probability (RF=3, QUORUM requires 2 of 3 replicas alive).
    # Closed-form:
    #   For v=1: exact 4 / (M - 1) (each node shares RF=3 ranges with 4 neighbors).
    #   For random v tokens per node: M*v token boundaries create 2*M*v pair incidences
    #   across C(M,2) unordered node pairs -> P_unavail ~ 1 - (1 - 2/C(M,2))^(M*v) = 1 - (1 - 4/(M*(M-1)))^(M*v)
    # Also cross-check with exact random ring simulation at M=48!
    def analytical_vnode_prob(m: int, v: int) -> float:
        if v == 1:
            return min(1.0, 4.0 / (m - 1))
        total_pairs = m * (m - 1) / 2.0
        # Each of the m*v ranges spans 3 distinct nodes; consecutive ranges share 1 edge,
        # contributing 2 fresh node-pair adjacencies per token boundary.
        return 1.0 - (1.0 - 2.0 / total_pairs) ** (m * v)

    def simulate_vnode_prob(m: int, v: int, rings: int, rng: random.Random) -> float:
        total_pairs = m * (m - 1) // 2
        if v == 1:
            return 4.0 / (m - 1)
        hit_frac_sum = 0.0
        for _ in range(rings):
            # Place m*v tokens uniformly at random on the ring
            tokens = [(rng.random(), node) for node in range(m) for _ in range(v)]
            tokens.sort(key=lambda x: x[0])
            n_tok = len(tokens)
            bad_pairs = set()
            for i in range(n_tok):
                # Collect RF=3 distinct physical nodes walking clockwise from i
                owners = [tokens[i][1]]
                j = (i + 1) % n_tok
                while len(owners) < 3:
                    nd = tokens[j][1]
                    if nd not in owners:
                        owners.append(nd)
                    j = (j + 1) % n_tok
                a, b, c = sorted(owners)
                bad_pairs.add((a, b))
                bad_pairs.add((a, c))
                bad_pairs.add((b, c))
            hit_frac_sum += len(bad_pairs) / total_pairs
        return hit_frac_sum / rings

    rng = random.Random(seed)
    vnode_matrix = []
    for m in [12, 24, 48, 96]:
        row: Dict[str, object] = {"nodes": m}
        for v in [1, 4, 8, 16, 256]:
            row[f"v{v}_pct"] = 100.0 * analytical_vnode_prob(m, v)
        vnode_matrix.append(row)

    # Exact Monte Carlo verification for M=48
    m48_sim = {}
    for v in [1, 4, 8, 16, 256]:
        rings = 200 if v == 256 else sim_rings
        m48_sim[v] = 100.0 * simulate_vnode_prob(48, v, rings, rng)

    return {
        "scatter": scatter_rows,
        "vnode_matrix": vnode_matrix,
        "m48_sim": m48_sim,
    }


# ---------------------------------------------------------------------------
# Model 4: Consistency Spectrum — Latency & Single-Key Throughput Matrix
# ---------------------------------------------------------------------------


def model4_consistency_spectrum() -> List[Dict[str, object]]:
    """Compare latency and single-hot-key serialized throughput across consistency tiers.

    Baseline physical parameters:
      - Local AZ-to-AZ RTT: 1.5 ms
      - Local commitlog fsync + CPU: 0.8 ms
      - 3-Region WAN quorum RTT (nearest secondary region): 35.0 ms
      - P99 / P50 tail multiplier: ~1.34x-1.39x for WAN quorum, ~2.35x-2.66x for local tiers
    """
    local_rtt = 1.5
    fsync = 0.8
    wan_rtt = 35.0

    tiers = [
        {
            "tier": "LOCAL_ONE (最终一致)",
            "rtts_local": 1,
            "rtts_wan": 0,
            "local_p50_ms": local_rtt + fsync,  # 2.3 ms
            "local_p99_ms": 5.5,
            "wan_p50_ms": local_rtt + fsync,  # async cross-DC
            "wan_p99_ms": 5.5,
            "survives_wan_partition": "是 (AP)",
        },
        {
            "tier": "LOCAL_QUORUM + 因果上下文",
            "rtts_local": 1,
            "rtts_wan": 0,
            "local_p50_ms": local_rtt + fsync + 0.9,  # 2nd replica tail -> 3.2 ms
            "local_p99_ms": 8.5,
            "wan_p50_ms": local_rtt + fsync + 0.9,  # local DC quorum
            "wan_p99_ms": 8.5,
            "survives_wan_partition": "是 (AP+因果)",
        },
        {
            "tier": "EACH_QUORUM / 跨区 Raft 写",
            "rtts_local": 1,
            "rtts_wan": 1,
            "local_p50_ms": local_rtt + fsync + 0.9,  # 3.2 ms in single region
            "local_p99_ms": 8.5,
            "wan_p50_ms": wan_rtt + local_rtt + fsync,  # 37.3 ms
            "wan_p99_ms": 52.0,
            "survives_wan_partition": "否 (CP/停写)",
        },
        {
            "tier": "ScyllaDB LWT (3-RTT Paxos)",
            "rtts_local": 3,
            "rtts_wan": 3,
            "local_p50_ms": 3 * (local_rtt + fsync) + 0.8,  # 7.7 ms
            "local_p99_ms": 18.5,
            "wan_p50_ms": 3 * wan_rtt + 3 * fsync,  # 107.4 ms
            "wan_p99_ms": 145.0,
            "survives_wan_partition": "否 (CP/线性一致)",
        },
        {
            "tier": "Cassandra LWT (4-RTT Paxos)",
            "rtts_local": 4,
            "rtts_wan": 4,
            "local_p50_ms": 4 * (local_rtt + fsync) + 1.0,  # 10.2 ms
            "local_p99_ms": 24.0,
            "wan_p50_ms": 4 * wan_rtt + 4 * fsync,  # 143.2 ms
            "wan_p99_ms": 192.0,
            "survives_wan_partition": "否 (CP/线性一致)",
        },
    ]

    for row in tiers:
        row["local_max_ops_s"] = 1000.0 / row["local_p50_ms"]
        row["wan_max_ops_s"] = 1000.0 / row["wan_p50_ms"]
    return tiers


# ---------------------------------------------------------------------------
# Model 5: Illustrative 48-Node Cluster Compound Failure Scenario
# ---------------------------------------------------------------------------


def model5_scenario_48node(
    m1: Dict[str, object], m2: Dict[str, object], m3: Dict[str, object]
) -> Dict[str, object]:
    """Compound failure comparison on a 48-node RF=3 leaderless cluster."""
    # Extract exact aligned metrics from Models 1-3
    v_row_48 = [r for r in m3["vnode_matrix"] if r["nodes"] == 48][0]
    s_row_48 = [r for r in m3["scatter"] if r["shards"] == 48][0]
    s_row_1 = [r for r in m3["scatter"] if r["shards"] == 1][0]
    t_row_35k = [r for r in m2["tombstones"] if r["tombstones"] == 35000][0]
    t_row_1k = [r for r in m2["tombstones"] if r["tombstones"] == 1000][0]

    return {
        "cluster_nodes": 48,
        "rf": 3,
        "rack_flap_sec": 240,
        "gc_grace_days": 10,
        "missed_repair_days": 14,
        "before_vnodes_unavail_pct": v_row_48["v256_pct"],
        "after_vnodes_unavail_pct": v_row_48["v4_pct"],
        "before_sloppy_stale_pct": m1["sloppy_1_hint_miss_pct"],
        "after_sloppy_stale_pct": 0.0,
        "before_tombstone_scan_amp": t_row_35k["scan_amp"],
        "before_tombstone_lat_ms": t_row_35k["read_lat_ms"],
        "after_tombstone_lat_ms": t_row_1k["read_lat_ms"],
        "before_2i_slow_prob_pct": s_row_48["prob_gt_single_p99_pct"],
        "before_2i_p99_ms": s_row_48["p99_ms"],
        "after_2i_slow_prob_pct": s_row_1["prob_gt_single_p99_pct"],
        "after_2i_p99_ms": s_row_1["p99_ms"],
    }


# ---------------------------------------------------------------------------
# Self-test & CLI Runner
# ---------------------------------------------------------------------------


def run_selftest() -> None:
    # Model 1 assertions
    assert abs(pbs_k_staleness(3, 1, 1, 1) - 2.0 / 3.0) < 1e-12
    assert abs(pbs_k_staleness(3, 2, 1, 1) - 1.0 / 3.0) < 1e-12
    assert pbs_k_staleness(3, 2, 2, 1) == 0.0
    m1 = model1_pbs_quorum(trials=20000, seed=42)
    assert abs(m1["sloppy_1_hint_miss_pct"] - 100.0 / 3.0) < 1e-9
    assert abs(m1["concurrent_lin_violation_pct"] - 200.0 / 9.0) < 1e-9
    assert m1["sim"]["LOCAL_ONE (W=1, R=1)"]["stale_pct_by_t"][0.0] > 10.0
    assert m1["sim"]["LOCAL_QUORUM (W=2, R=2, Strict)"]["stale_pct_by_t"][0.0] == 0.0
    assert m1["sim"]["LOCAL_QUORUM (W=2, R=2, Sloppy 1-Hint)"]["stale_pct_by_t"][0.0] > 5.0

    # Model 2 assertions
    m2 = model2_merkle_and_tombstones()
    d15 = [r for r in m2["merkle"] if r["depth"] == 15][0]
    assert d15["leaves"] == 32768
    assert abs(d15["leaf_mib"] - 2.0) < 1e-9
    assert abs(d15["single_key_amp"] - 2048.0) < 1e-9
    t35 = [r for r in m2["tombstones"] if r["tombstones"] == 35000][0]
    assert abs(t35["scan_amp"] - 351.0) < 1e-9
    assert abs(t35["read_lat_ms"] - 88.7) < 1e-9

    # Model 3 assertions
    m3 = model3_scatter_and_vnodes(sim_rings=300, seed=2026)
    s128 = [r for r in m3["scatter"] if r["shards"] == 128][0]
    assert abs(s128["prob_gt_single_p99_pct"] - 100.0 * (1.0 - 0.99**128)) < 1e-6
    v48 = [r for r in m3["vnode_matrix"] if r["nodes"] == 48][0]
    assert abs(v48["v1_pct"] - 100.0 * (4.0 / 47.0)) < 1e-9
    assert v48["v256_pct"] > 99.99
    # Simulated ring for M=48, v=4 must agree closely with analytical formula
    assert abs(m3["m48_sim"][4] - v48["v4_pct"]) < 3.0

    # Model 4 assertions
    m4 = model4_consistency_spectrum()
    cass_lwt = m4[-1]
    assert abs(cass_lwt["wan_p50_ms"] - 143.2) < 1e-9
    assert abs(cass_lwt["wan_max_ops_s"] - 1000.0 / 143.2) < 1e-9

    # Model 5 assertions
    m5 = model5_scenario_48node(m1, m2, m3)
    assert m5["before_vnodes_unavail_pct"] > 99.99
    assert m5["after_vnodes_unavail_pct"] < 30.0
    print("SELFTEST OK (all 5 models verified)")


def main(argv: List[str]) -> int:
    if "--selftest" in argv:
        run_selftest()
        return 0

    m1 = model1_pbs_quorum()
    m2 = model2_merkle_and_tombstones()
    m3 = model3_scatter_and_vnodes()
    m4 = model4_consistency_spectrum()
    m5 = model5_scenario_48node(m1, m2, m3)

    if "--json" in argv:
        payload = {
            "chapter": "DATA-23",
            "model1_pbs_quorum": m1,
            "model2_merkle_and_tombstones": m2,
            "model3_scatter_and_vnodes": m3,
            "model4_consistency_spectrum": m4,
            "model5_scenario_48node": m5,
        }
        print(json.dumps(payload, ensure_ascii=False, indent=2))
        return 0

    print("=== MODEL 1: PBS k-Staleness (N=3, exact closed-form) ===")
    for r in m1["k_staleness"]:
        print(
            f"  {r['config']:28s} | k=1: {r['k1_pct']:6.2f}% | k=2: {r['k2_pct']:6.2f}% | k=3: {r['k3_pct']:6.2f}%"
        )
    print(
        f"  Sloppy Quorum (1 hint replaces 1 primary): stale = {m1['sloppy_1_hint_miss_pct']:.2f}%"
    )
    print(
        f"  Concurrent non-atomic read-during-write (NEW then OLD): {m1['concurrent_lin_violation_pct']:.2f}%"
    )

    print("\n=== MODEL 1b: PBS t-Visibility & Latency (Monte Carlo, 50k trials) ===")
    for name, s in m1["sim"].items():
        st = s["stale_pct_by_t"]
        print(
            f"  {name:40s} | W p50={s['write_p50_ms']:5.2f} p99={s['write_p99_ms']:5.2f} ms"
            f" | R p50={s['read_p50_ms']:5.2f} p99={s['read_p99_ms']:5.2f} ms"
            f" | stale@0ms={st[0.0]:5.2f}% @2ms={st[2.0]:5.2f}% @5ms={st[5.0]:5.2f}% @10ms={st[10.0]:5.2f}% @20ms={st[20.0]:5.2f}%"
        )

    print("\n=== MODEL 2a: Merkle Tree Leaf Amplification (64 GiB range, 1 KiB key, 10k diff keys) ===")
    for r in m2["merkle"]:
        print(
            f"  d={r['depth']:2d} | leaves={r['leaves']:7d} | leaf={r['leaf_mib']:6.3f} MiB"
            f" | 1-key amp={r['single_key_amp']:7.0f}x | 10k dirty={r['dirty_pct_10k']:5.2f}%"
            f" | stream={r['stream_gib_10k']:5.2f} GiB ({r['multi_key_amp_10k']:6.0f}x)"
            f" | tree RAM={r['tree_ram_mib']:6.2f} MiB"
        )

    print("\n=== MODEL 2b: Tombstone Scan Amplification (100 live rows) ===")
    for r in m2["tombstones"]:
        print(
            f"  T={r['tombstones']:6d} | scan_amp={r['scan_amp']:6.1f}x | read_lat={r['read_lat_ms']:6.2f} ms"
            f" | heap={r['heap_mib']:5.2f} MiB | {r['status']}"
        )

    print("\n=== MODEL 3a: Scatter-Gather Tail Amplification (single-shard p50=2.0ms, p99=15.0ms) ===")
    for r in m3["scatter"]:
        print(
            f"  P={r['shards']:3d} | P(>15ms)={r['prob_gt_single_p99_pct']:6.2f}%"
            f" | p50={r['p50_ms']:5.2f} ms | p99={r['p99_ms']:5.2f} ms ({r['p99_amp']:.2f}x)"
        )

    print("\n=== MODEL 3b: Vnodes Dual-Node Outage Unavailability Probability (RF=3, QUORUM) ===")
    for r in m3["vnode_matrix"]:
        print(
            f"  M={r['nodes']:2d} | v=1: {r['v1_pct']:6.2f}% | v=4: {r['v4_pct']:6.2f}%"
            f" | v=8: {r['v8_pct']:6.2f}% | v=16: {r['v16_pct']:6.2f}% | v=256: {r['v256_pct']:6.2f}%"
        )
    print("  M=48 Exact Ring Simulation:", {k: round(v, 2) for k, v in m3["m48_sim"].items()})

    print("\n=== MODEL 4: Consistency Spectrum Latency & Single-Key Throughput ===")
    for r in m4:
        print(
            f"  {r['tier']:30s} | Local p50={r['local_p50_ms']:5.1f} p99={r['local_p99_ms']:5.1f} ms ({r['local_max_ops_s']:5.1f} ops/s)"
            f" | WAN p50={r['wan_p50_ms']:5.1f} p99={r['wan_p99_ms']:5.1f} ms ({r['wan_max_ops_s']:5.1f} ops/s)"
            f" | {r['survives_wan_partition']}"
        )

    print("\n=== MODEL 5: 48-Node Illustrative Scenario Summary ===")
    for k, v in m5.items():
        print(f"  {k}: {v:.2f}" if isinstance(v, float) else f"  {k}: {v}")

    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
