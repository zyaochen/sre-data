#!/usr/bin/env python3
"""Recompute the data engineering arithmetic used in the book (DATA-22 lists every formula).

  python3 tools/arith.py btree 100000000 16 200 24 0.7 10000 95   # B+Tree height, internal RAM & IOPS
  python3 tools/arith.py lsm_waf 4 10 1                           # Leveled vs Tiered LSM WAF & SAF
  python3 tools/arith.py wal_sync 2.0 32 512                      # 2ms fsync, batch 32 -> group TPS & MiB/s
  python3 tools/arith.py mvcc_bloat 5000 1800 256 50              # 5k TPS * 1800s long tx -> bloat GiB
  python3 tools/arith.py pool 4000 5 32                           # 4k QPS * 5ms on 32 conns -> Erlang-C wait
  python3 tools/arith.py pitr 2048 512 128 64 8                   # 2TiB snap + 128GiB WAL + 8MiB/s catch-up
  python3 tools/arith.py bitrot 48 14                             # 48 TB array scan at 10^-14 BER -> URE prob
  python3 tools/arith.py quorum 5 3 3 99.9                        # N=5, W=3, R=3 at 99.9% node availability
  python3 tools/arith.py raft_lease 1000 500 10 200               # 1000ms lease, 500ppm drift, 10ms RTT, 200ms GC
  python3 tools/arith.py etcd_quota 2000 1024 8 1.25              # 2k write/s * 1KiB vs 8GiB BoltDB quota
  python3 tools/arith.py repl_lag 8000 2000 10 1000               # 8k vs 2k TPS for 10min, post 1k -> lag, peak & drain
  python3 tools/arith.py shard_hotspot 64 128000 1.2 100000       # 64 shards, 128k QPS, Zipf s=1.2 -> skew
  python3 tools/arith.py ddl_copy 200000000 20000 3000 15000      # 200M rows online DDL copy + binlog catch-up
  python3 tools/arith.py bloom 100000000 0.01                     # 100M keys at 1% FP -> bits/key, k & MiB
  python3 tools/arith.py cache_miss 100000 99.5 95.0 1            # 99.5% -> 95% hit drop -> 10x origin DB spike
  python3 tools/arith.py redis_cow 32 50000 60 4                  # 32GiB Redis, 50k w/s * 60s RDB -> CoW GiB
  python3 tools/arith.py kafka_lag 120 200 500 64                 # 120GiB backlog, 200/500 MiB/s, 64GiB pagecache
  python3 tools/arith.py es_shards 1800 3600 64 30 4              # 1.8TiB across 3600 shards on 64GiB heap
  python3 tools/arith.py ec_rebuild 8 4 16 4 1.5                  # RS(8+4), 16TB drive, 4h rebuild, 1.5% AFR
  python3 tools/arith.py hnsw_mem 100000000 768 16 4 512 32       # 100M*768d HNSW RAM + 512GiB KV pool
  python3 tools/arith.py ebs_burst 200 2400                       # 200GiB gp2 @ 2400 IOPS -> burst depletion & drop
  python3 tools/arith.py run 26                                   # Execute calc/26.py (or 01..26 / all)

Standard library only.
"""

import math
import subprocess
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent


def btree_stats(
    rows,
    page_kib=16.0,
    row_bytes=200.0,
    key_ptr_bytes=24.0,
    fill_factor=0.7,
    qps=10000.0,
    leaf_hit_pct=95.0,
):
    """Return (fanout, leaf_pages, height, internal_gib, disk_read_iops) for a B+Tree."""
    if (
        rows < 1
        or page_kib <= 0
        or row_bytes <= 0
        or key_ptr_bytes <= 0
        or not (0.1 <= fill_factor <= 1.0)
        or qps < 0
        or not (0.0 <= leaf_hit_pct <= 100.0)
    ):
        raise ValueError("invalid B+Tree geometry or workload parameters")
    eff_page_bytes = page_kib * 1024.0 * fill_factor
    leaf_cap = max(1, math.floor(eff_page_bytes / row_bytes))
    fanout = max(2, math.floor(eff_page_bytes / key_ptr_bytes))
    leaf_pages = max(1, math.ceil(rows / leaf_cap))
    height = 1 if leaf_pages == 1 else 1 + math.ceil(math.log(leaf_pages, fanout))
    internal_pages = sum(math.ceil(leaf_pages / (fanout**k)) for k in range(1, height))
    internal_gib = (internal_pages * page_kib) / (1024.0 * 1024.0)
    disk_iops = qps * (1.0 - leaf_hit_pct / 100.0)
    return fanout, leaf_pages, height, internal_gib, disk_iops


def lsm_amplification(levels, size_ratio=10.0, wal_factor=1.0):
    """Return (waf_leveled, saf_leveled, waf_tiered, saf_tiered) for an L-level LSM-Tree."""
    lv = int(levels)
    t = float(size_ratio)
    if lv < 1 or t < 2.0 or wal_factor < 0.0:
        raise ValueError("levels >= 1, size_ratio >= 2, and wal_factor >= 0 required")
    waf_leveled = wal_factor + 1.0 + (lv - 1) * t
    saf_leveled = 1.0 + 1.0 / (t - 1.0)
    waf_tiered = wal_factor + float(lv)
    saf_tiered = t
    return waf_leveled, saf_leveled, waf_tiered, saf_tiered


def wal_group_commit(fsync_ms, batch_size=1, tx_bytes=512.0):
    """Return (serial_tps, group_tps, wal_mib_s) given fsync latency and group commit batch."""
    if fsync_ms <= 0 or batch_size < 1 or tx_bytes <= 0:
        raise ValueError("fsync_ms > 0, batch_size >= 1, and tx_bytes > 0 required")
    serial_tps = 1000.0 / fsync_ms
    group_tps = serial_tps * batch_size
    wal_mib_s = (group_tps * tx_bytes) / (1024.0 * 1024.0)
    return serial_tps, group_tps, wal_mib_s


def mvcc_bloat_stats(write_tps, hold_sec, tuple_bytes=256.0, live_gib=50.0):
    """Return (dead_tuples, bloat_gib, total_to_live_ratio) held by a long snapshot."""
    if write_tps < 0 or hold_sec < 0 or tuple_bytes <= 0 or live_gib <= 0:
        raise ValueError(
            "non-negative write_tps/hold_sec and positive tuple_bytes/live_gib required"
        )
    dead_tuples = write_tps * hold_sec
    bloat_gib = (dead_tuples * tuple_bytes) / (1024.0**3)
    ratio = (live_gib + bloat_gib) / live_gib
    return dead_tuples, bloat_gib, ratio


def pool_sizing(qps, service_ms, pool_size):
    """Return (active_conns, util_pct, erlang_c, wait_ms, total_ms) via Little's Law & M/M/c."""
    c = int(pool_size)
    if qps < 0 or service_ms <= 0 or c < 1:
        raise ValueError("qps >= 0, service_ms > 0, and pool_size >= 1 required")
    active = qps * (service_ms / 1000.0)
    rho = active / c
    if rho >= 1.0:
        raise ValueError(
            "pool saturated: offered load active_conns >= pool_size (util >= 100%)"
        )
    if active == 0.0:
        return 0.0, 0.0, 0.0, 0.0, float(service_ms)
    term = 1.0
    sum_terms = 1.0
    for k in range(1, c):
        term *= active / k
        sum_terms += term
    last_term = (term * (active / c)) / (1.0 - rho)
    erlang_c = last_term / (sum_terms + last_term)
    wait_ms = (erlang_c * service_ms) / (c * (1.0 - rho))
    return active, rho * 100.0, erlang_c, wait_ms, service_ms + wait_ms


def pitr_rto(snapshot_gib, restore_mib_s, wal_gib, replay_mib_s, ingest_mib_s=0.0):
    """Return (restore_s, replay_s, catchup_s, total_min) for snapshot + WAL PITR & catch-up."""
    if (
        snapshot_gib < 0
        or restore_mib_s <= 0
        or wal_gib < 0
        or replay_mib_s <= 0
        or ingest_mib_s < 0
    ):
        raise ValueError(
            "non-negative sizes/ingest and positive restore/replay rates required"
        )
    if ingest_mib_s > 0 and ingest_mib_s >= replay_mib_s:
        raise ValueError(
            "replay_mib_s must exceed ingest_mib_s to converge during catch-up"
        )
    restore_s = (snapshot_gib * 1024.0) / restore_mib_s
    replay_s = (wal_gib * 1024.0) / replay_mib_s
    catchup_s = (
        ((restore_s + replay_s) * ingest_mib_s) / (replay_mib_s - ingest_mib_s)
        if ingest_mib_s > 0
        else 0.0
    )
    total_min = (restore_s + replay_s + catchup_s) / 60.0
    return restore_s, replay_s, catchup_s, total_min


def bitrot_ure_prob(array_tb, ber_exp=14.0):
    """Return (total_bits, expected_errors, ure_prob) across decimal TB at BER = 10^(-ber_exp)."""
    if array_tb <= 0 or ber_exp <= 0:
        raise ValueError("array_tb > 0 and ber_exp > 0 required")
    total_bits = array_tb * 8.0e12
    expected_errors = total_bits * (10.0 ** (-ber_exp))
    ure_prob = -math.expm1(-expected_errors)
    return total_bits, expected_errors, ure_prob


def quorum_availability(n, w=None, r=None, node_avail_pct=99.9):
    """Return (strict, overlap, write_tol, read_tol, write_unavail, read_unavail) for (N, W, R)."""
    nodes = int(n)
    if nodes < 1:
        raise ValueError("n >= 1 required")
    wq = nodes // 2 + 1 if w is None else int(w)
    rq = nodes // 2 + 1 if r is None else int(r)
    p = node_avail_pct / 100.0
    if not (1 <= wq <= nodes and 1 <= rq <= nodes) or not (0.0 < p <= 1.0):
        raise ValueError("1 <= w, r <= n and node_avail_pct in (0, 100] required")
    q = 1.0 - p
    w_unavail = sum(
        math.comb(nodes, k) * (p**k) * (q ** (nodes - k)) for k in range(wq)
    )
    r_unavail = sum(
        math.comb(nodes, k) * (p**k) * (q ** (nodes - k)) for k in range(rq)
    )
    strict = (rq + wq) > nodes
    overlap = max(0, rq + wq - nodes)
    return strict, overlap, nodes - wq, nodes - rq, w_unavail, r_unavail


def raft_lease_bound(lease_ms, max_drift_ppm, rtt_ms, gc_pause_ms=0.0):
    """Return (drift_guard_ms, safe_window_ms, is_safe) for leader lease under drift, RTT & GC."""
    if lease_ms <= 0 or max_drift_ppm < 0 or rtt_ms < 0 or gc_pause_ms < 0:
        raise ValueError("lease_ms > 0 and non-negative drift/rtt/gc_pause required")
    rho = max_drift_ppm * 1e-6
    if rho >= 1.0:
        raise ValueError("max_drift_ppm must be < 1,000,000")
    effective_ms = lease_ms * (1.0 - rho) / (1.0 + rho)
    drift_guard_ms = lease_ms - effective_ms
    safe_window_ms = effective_ms - rtt_ms - gc_pause_ms
    return drift_guard_ms, safe_window_ms, safe_window_ms > 0.0


def etcd_quota_tte(write_qps, entry_bytes=1024.0, quota_gib=8.0, page_overhead=1.25):
    """Return (growth_mib_min, max_revisions, tte_hours) before BoltDB NOSPACE alarm."""
    if write_qps <= 0 or entry_bytes <= 0 or quota_gib <= 0 or page_overhead < 1.0:
        raise ValueError(
            "positive write_qps/entry_bytes/quota_gib and page_overhead >= 1 required"
        )
    eff_bytes = entry_bytes * page_overhead
    bytes_per_s = write_qps * eff_bytes
    growth_mib_min = (bytes_per_s * 60.0) / (1024.0**2)
    quota_bytes = quota_gib * (1024.0**3)
    max_revisions = math.floor(quota_bytes / eff_bytes)
    tte_hours = (quota_bytes / bytes_per_s) / 3600.0
    return growth_mib_min, max_revisions, tte_hours


def replication_lag(primary_tps, apply_tps, burst_min, post_tps=None):
    """Return (backlog_tx, end_lag_sec, peak_lag_sec, peak_min, catchup_min) for a primary write burst.

    Lag is commit-time lag of the transaction being applied. It keeps rising after the burst
    until the replica has applied every burst transaction (at peak_min, counted from burst
    start); catchup_min is counted from burst end.
    """
    if primary_tps <= 0 or apply_tps <= 0 or burst_min <= 0:
        raise ValueError("primary_tps, apply_tps, and burst_min must be positive")
    if primary_tps <= apply_tps:
        return 0.0, 0.0, 0.0, 0.0, 0.0
    steady = 0.5 * apply_tps if post_tps is None else float(post_tps)
    if steady < 0 or steady >= apply_tps:
        raise ValueError("0 <= post_tps < apply_tps required for lag recovery")
    burst_s = burst_min * 60.0
    backlog_tx = (primary_tps - apply_tps) * burst_s
    end_lag_sec = burst_s * (1.0 - apply_tps / primary_tps)
    peak_lag_sec = burst_s * (primary_tps / apply_tps - 1.0)
    peak_min = burst_min * primary_tps / apply_tps
    catchup_min = (backlog_tx / (apply_tps - steady)) / 60.0
    return backlog_tx, end_lag_sec, peak_lag_sec, peak_min, catchup_min


def _harmonic_generalized(n, s):
    """Generalized harmonic number H_{n, s} = sum_{k=1..n} k^(-s) via exact head + Euler-Maclaurin."""
    m = min(n, 4096)
    head = sum(k ** (-s) for k in range(1, m + 1))
    if n <= m:
        return head
    kf, mf = float(n), float(m)
    if abs(s - 1.0) < 1e-12:
        tail = (
            math.log(kf / mf)
            + 0.5 * (1.0 / kf - 1.0 / mf)
            - (1.0 / 12.0) * (1.0 / (kf**2) - 1.0 / (mf**2))
        )
    else:
        tail = (
            (kf ** (1.0 - s) - mf ** (1.0 - s)) / (1.0 - s)
            + 0.5 * (kf ** (-s) - mf ** (-s))
            - (s / 12.0) * (kf ** (-s - 1.0) - mf ** (-s - 1.0))
        )
    return head + tail


def shard_skew(shards, total_qps, zipf_s=1.0, num_keys=100000):
    """Return (mean_qps, hot_shard_qps, skew_ratio) under Zipfian key skew or balls-into-bins."""
    m = int(shards)
    k = int(num_keys)
    if m < 1 or total_qps <= 0 or zipf_s < 0 or k < 1:
        raise ValueError(
            "shards >= 1, num_keys >= 1, total_qps > 0, and zipf_s >= 0 required"
        )
    mean_qps = total_qps / m
    if m == 1:
        return mean_qps, mean_qps, 1.0
    if zipf_s == 0.0:
        hot_shard_qps = mean_qps + math.sqrt(2.0 * mean_qps * math.log(m))
    else:
        top_share = 1.0 / _harmonic_generalized(k, zipf_s)
        hot_key_qps = total_qps * top_share
        hot_shard_qps = hot_key_qps + (total_qps - hot_key_qps) / m
    return mean_qps, hot_shard_qps, hot_shard_qps / mean_qps


def online_ddl_window(rows, copy_rate_rows_s, dml_rows_s, apply_rate_rows_s):
    """Return (copy_s, catchup_s, total_min) for shadow table copy + binlog DML catch-up."""
    if rows <= 0 or copy_rate_rows_s <= 0 or dml_rows_s < 0 or apply_rate_rows_s <= 0:
        raise ValueError("rows > 0, copy/apply rates > 0, and dml_rows_s >= 0 required")
    if dml_rows_s >= apply_rate_rows_s:
        raise ValueError(
            "apply_rate_rows_s must exceed dml_rows_s for online DDL to converge"
        )
    copy_s = rows / copy_rate_rows_s
    backlog_dml = dml_rows_s * copy_s
    catchup_s = backlog_dml / (apply_rate_rows_s - dml_rows_s)
    total_min = (copy_s + catchup_s) / 60.0
    return copy_s, catchup_s, total_min


def bloom_filter_stats(num_keys, target_fp=0.01):
    """Return (bits_per_key, hash_k, mem_mib, actual_fp) for an optimal Bloom filter."""
    if num_keys <= 0 or not (0.0 < target_fp < 1.0):
        raise ValueError("num_keys > 0 and target_fp in (0, 1) required")
    ln2 = math.log(2.0)
    bits_per_key = -math.log(target_fp) / (ln2 * ln2)
    hash_k = max(1, round(bits_per_key * ln2))
    mem_mib = (num_keys * bits_per_key) / (8.0 * 1024.0 * 1024.0)
    actual_fp = (1.0 - math.exp(-hash_k / bits_per_key)) ** hash_k
    return bits_per_key, hash_k, mem_mib, actual_fp


def cache_origin_load(total_qps, normal_hit_pct, degraded_hit_pct, jitter_factor=1.0):
    """Return (normal_db_qps, spike_db_qps, load_multiplier) on cache miss surge / TTL jitter."""
    if (
        total_qps <= 0
        or not (0.0 <= degraded_hit_pct <= normal_hit_pct < 100.0)
        or jitter_factor < 1.0
    ):
        raise ValueError(
            "total_qps > 0, 0 <= degraded_hit_pct <= normal_hit_pct < 100, jitter_factor >= 1"
        )
    normal_db_qps = total_qps * (1.0 - normal_hit_pct / 100.0)
    extra_miss_qps = total_qps * ((normal_hit_pct - degraded_hit_pct) / 100.0)
    spike_db_qps = normal_db_qps + extra_miss_qps / jitter_factor
    return normal_db_qps, spike_db_qps, spike_db_qps / normal_db_qps


def redis_cow_overhead(dataset_gib, write_ops_s, rdb_save_s, page_kib=4.0):
    """Return (dirty_pct, cow_gib, peak_rss_gib) during fork() RDB/AOF snapshot."""
    if dataset_gib <= 0 or write_ops_s < 0 or rdb_save_s < 0 or page_kib <= 0:
        raise ValueError(
            "dataset_gib > 0, page_kib > 0, and non-negative writes/duration required"
        )
    total_pages = (dataset_gib * 1024.0 * 1024.0) / page_kib
    touches = write_ops_s * rdb_save_s
    dirty_frac = -math.expm1(-touches / total_pages)
    cow_gib = dataset_gib * dirty_frac
    return dirty_frac * 100.0, cow_gib, dataset_gib + cow_gib


def kafka_catchup_pagecache(backlog_gib, produce_mib_s, consume_mib_s, pagecache_gib):
    """Return (cache_window_s, catchup_s, is_cold_read) for consumer lag vs broker pagecache."""
    if (
        backlog_gib < 0
        or produce_mib_s <= 0
        or consume_mib_s <= produce_mib_s
        or pagecache_gib <= 0
    ):
        raise ValueError(
            "backlog_gib >= 0, pagecache_gib > 0, and consume_mib_s > produce_mib_s > 0 required"
        )
    cache_window_s = (pagecache_gib * 1024.0) / produce_mib_s
    catchup_s = (backlog_gib * 1024.0) / (consume_mib_s - produce_mib_s)
    is_cold_read = backlog_gib > pagecache_gib
    return cache_window_s, catchup_s, is_cold_read


def es_shard_bloat(
    total_data_gib,
    current_shards,
    jvm_heap_gib,
    target_shard_gib=30.0,
    heap_mib_per_shard=4.0,
):
    """Return (avg_shard_gib, shards_per_gib_heap, meta_heap_gib, rec_shards) for ES sizing."""
    shards = int(current_shards)
    if (
        total_data_gib <= 0
        or shards < 1
        or jvm_heap_gib <= 0
        or target_shard_gib <= 0
        or heap_mib_per_shard <= 0
    ):
        raise ValueError(
            "positive data, shards, heap, target_shard_gib, and heap_mib required"
        )
    avg_shard_gib = total_data_gib / shards
    shards_per_gib = shards / jvm_heap_gib
    meta_heap_gib = (shards * heap_mib_per_shard) / 1024.0
    rec_shards = max(1, math.ceil(total_data_gib / target_shard_gib))
    return avg_shard_gib, shards_per_gib, meta_heap_gib, rec_shards


def ec_rebuild_stats(k, m, failed_drive_tb, rebuild_hours, afr_pct=1.5):
    """Return (overhead_ratio, repair_read_tb, rebuild_gbps, durability_nines) for RS(k+m)."""
    dk, dm = int(k), int(m)
    lam = afr_pct / 100.0
    if (
        dk < 1
        or dm < 1
        or failed_drive_tb <= 0
        or rebuild_hours <= 0
        or not (0.0 < lam < 1.0)
    ):
        raise ValueError(
            "k >= 1, m >= 1, positive drive_tb/rebuild_hours, and AFR in (0, 100)"
        )
    n = dk + dm
    overhead_ratio = n / dk
    repair_read_tb = dk * failed_drive_tb
    rebuild_gb_s = (repair_read_tb * 1000.0) / (rebuild_hours * 3600.0)
    rebuild_gbps = rebuild_gb_s * 8.0
    mu = 8760.0 / rebuild_hours
    stripe_loss_rate = (dm + 1) * math.comb(n, dm + 1) * (lam ** (dm + 1)) / (mu**dm)
    durability_nines = -math.log10(min(1.0, stripe_loss_rate))
    return overhead_ratio, repair_read_tb, rebuild_gbps, durability_nines


def hnsw_kv_footprint(
    num_vectors,
    dim,
    m_links=16,
    bytes_per_elem=4.0,
    kv_pool_gib=0.0,
    kv_entry_mib=32.0,
):
    """Return (vec_gib, graph_gib, total_gib, sq8_gib, kv_entries) for HNSW & distributed KV."""
    n = int(num_vectors)
    d = int(dim)
    m = int(m_links)
    if (
        n < 1
        or d < 1
        or m < 1
        or bytes_per_elem <= 0
        or kv_pool_gib < 0
        or kv_entry_mib <= 0
    ):
        raise ValueError(
            "positive vector/dim/M/elem_bytes/kv_entry_mib and kv_pool_gib >= 0"
        )
    gib = 1024.0**3
    vec_gib = (n * d * bytes_per_elem) / gib
    graph_gib = (n * 2.0 * m * 4.0) / gib
    total_gib = vec_gib + graph_gib
    sq8_gib = (n * (d * 1.0 + 2.0 * m * 4.0)) / gib
    kv_entries = (
        math.floor((kv_pool_gib * 1024.0) / kv_entry_mib) if kv_pool_gib > 0 else 0
    )
    return vec_gib, graph_gib, total_gib, sq8_gib, kv_entries


def ebs_burst_depletion(
    vol_gib,
    demand_iops,
    burst_cap_iops=3000.0,
    bucket_credits=5_400_000.0,
):
    """Return (base_iops, burst_iops, deplete_min, refill_idle_h, drop_ratio_x) for AWS EBS gp2."""
    if vol_gib <= 0 or demand_iops <= 0 or burst_cap_iops <= 0 or bucket_credits <= 0:
        raise ValueError(
            "positive vol_gib, demand_iops, burst_cap_iops, and bucket_credits required"
        )
    base_iops = max(100.0, min(16_000.0, 3.0 * vol_gib))
    burst_iops = max(burst_cap_iops, base_iops)
    eff_demand = min(demand_iops, burst_iops)
    if eff_demand > base_iops:
        deplete_min = (bucket_credits / (eff_demand - base_iops)) / 60.0
        drop_ratio_x = eff_demand / base_iops
    else:
        deplete_min = math.inf
        drop_ratio_x = 1.0
    refill_idle_h = (bucket_credits / base_iops) / 3600.0
    return base_iops, burst_iops, deplete_min, refill_idle_h, drop_ratio_x


def run(cmd, a):
    if cmd == "run":
        target = a[0] if a else "all"
        calc_dir = ROOT / "calc"
        scripts = (
            sorted(calc_dir.glob("[0-9][0-9].py"))
            if target == "all"
            else [calc_dir / f"{int(target):02d}.py"]
        )
        out_chunks = []
        for p in scripts:
            if not p.is_file():
                raise ValueError(f"not found: {p}")
            res = subprocess.run(
                [sys.executable, str(p)], check=True, capture_output=True, text=True
            )
            if target == "all":
                out_chunks.append(f"--- {p.name} ---\n{res.stdout.rstrip()}")
            else:
                out_chunks.append(res.stdout.rstrip())
        return "\n".join(out_chunks)
    f = [float(x) for x in a]
    if cmd == "btree":
        args = [f[0]] + f[1:7]
        fanout, leaves, h, int_gib, iops = btree_stats(*args)
        return (
            f"fanout {fanout}, leaf pages {leaves:,}, height {h}, "
            f"internal RAM {int_gib:.2f} GiB, disk read {iops:.1f} IOPS"
        )
    if cmd == "lsm_waf":
        sr = f[1] if len(f) > 1 else 10.0
        wf = f[2] if len(f) > 2 else 1.0
        wl, sl, wt, st = lsm_amplification(int(f[0]), sr, wf)
        return f"leveled WAF {wl:.1f}x / SAF {sl:.2f}x, tiered WAF {wt:.1f}x / SAF {st:.1f}x"
    if cmd == "wal_sync":
        bs = int(f[1]) if len(f) > 1 else 1
        tb = f[2] if len(f) > 2 else 512.0
        stps, gtps, mib = wal_group_commit(f[0], bs, tb)
        return (
            f"serial {stps:.1f} TPS, group(x{bs}) {gtps:.1f} TPS, WAL {mib:.2f} MiB/s"
        )
    if cmd == "mvcc_bloat":
        tb = f[2] if len(f) > 2 else 256.0
        lg = f[3] if len(f) > 3 else 50.0
        dead, bloat, ratio = mvcc_bloat_stats(f[0], f[1], tb, lg)
        return f"dead tuples {dead:,.0f}, bloat {bloat:.2f} GiB, table size {ratio:.2f}x live"
    if cmd == "pool":
        act, util, ec, w_ms, tot_ms = pool_sizing(f[0], f[1], int(f[2]))
        return (
            f"active {act:.1f}, util {util:.1f}%, Erlang-C {ec:.1%}, "
            f"queue wait {w_ms:.2f} ms, total {tot_ms:.2f} ms"
        )
    if cmd == "pitr":
        ing = f[4] if len(f) > 4 else 0.0
        rs, rps, cs, tmin = pitr_rto(f[0], f[1], f[2], f[3], ing)
        return (
            f"restore {rs:.0f} s + replay {rps:.0f} s + catch-up {cs:.0f} s "
            f"= RTO {tmin:.1f} min"
        )
    if cmd == "bitrot":
        ber = f[1] if len(f) > 1 else 14.0
        _, lam, prob = bitrot_ure_prob(f[0], ber)
        return f"expected UREs {lam:.3f}, P(>=1 URE) {prob:.2%}"
    if cmd == "quorum":
        wq = int(f[1]) if len(f) > 1 else None
        rq = int(f[2]) if len(f) > 2 else None
        av = f[3] if len(f) > 3 else 99.9
        strict, ov, wt, rt, wu, ru = quorum_availability(int(f[0]), wq, rq, av)
        tag = f"strict (overlap={ov})" if strict else "eventual (overlap=0)"
        return (
            f"{tag}, fault tol W={wt}/R={rt}, "
            f"write avail {1.0 - wu:.6%}, read avail {1.0 - ru:.6%}"
        )
    if cmd == "raft_lease":
        gc = f[3] if len(f) > 3 else 0.0
        guard, win, ok = raft_lease_bound(f[0], f[1], f[2], gc)
        state = "SAFE" if ok else "UNSAFE (split-brain risk)"
        return f"drift guard {guard:.2f} ms, safe window {win:+.2f} ms -> {state}"
    if cmd == "etcd_quota":
        eb = f[1] if len(f) > 1 else 1024.0
        qg = f[2] if len(f) > 2 else 8.0
        po = f[3] if len(f) > 3 else 1.25
        g_min, revs, hrs = etcd_quota_tte(f[0], eb, qg, po)
        return f"growth {g_min:.1f} MiB/min, max revisions {revs:,}, NOSPACE in {hrs:.2f} h"
    if cmd == "repl_lag":
        pt = f[3] if len(f) > 3 else None
        btx, esec, psec, pmin, cmin = replication_lag(f[0], f[1], f[2], pt)
        return (
            f"backlog {btx:,.0f} tx, lag at burst end {esec:.0f} s, "
            f"peak lag {psec:.0f} s at {pmin:.1f} min, catch-up {cmin:.1f} min after burst"
        )
    if cmd == "shard_hotspot":
        zs = f[2] if len(f) > 2 else 1.0
        nk = int(f[3]) if len(f) > 3 else 100000
        mq, hq, sk = shard_skew(int(f[0]), f[1], zs, nk)
        return f"mean {mq:.1f} QPS/shard, hottest {hq:.1f} QPS/shard ({sk:.2f}x skew)"
    if cmd == "ddl_copy":
        cs, cus, tmin = online_ddl_window(f[0], f[1], f[2], f[3])
        return f"copy {cs:.0f} s + binlog catch-up {cus:.0f} s = {tmin:.1f} min total"
    if cmd == "bloom":
        fp = f[1] if len(f) > 1 else 0.01
        bpk, hk, mib, afp = bloom_filter_stats(f[0], fp)
        return f"{bpk:.2f} bits/key, k={hk} hashes, {mib:.1f} MiB, actual FP {afp:.3%}"
    if cmd == "cache_miss":
        jf = f[3] if len(f) > 3 else 1.0
        ndb, sdb, mult = cache_origin_load(f[0], f[1], f[2], jf)
        return f"origin DB {ndb:.0f} -> {sdb:.0f} QPS ({mult:.2f}x load multiplier)"
    if cmd == "redis_cow":
        pk = f[3] if len(f) > 3 else 4.0
        dpct, cow, rss = redis_cow_overhead(f[0], f[1], f[2], pk)
        return f"dirtied {dpct:.1f}% pages, CoW +{cow:.2f} GiB, peak RSS {rss:.2f} GiB"
    if cmd == "kafka_lag":
        cwin, cs, cold = kafka_catchup_pagecache(f[0], f[1], f[2], f[3])
        mode = "COLD DISK READ" if cold else "in pagecache"
        return f"pagecache window {cwin:.0f} s, catch-up {cs:.0f} s ({mode})"
    if cmd == "es_shards":
        tg = f[3] if len(f) > 3 else 30.0
        hm = f[4] if len(f) > 4 else 4.0
        avg_g, spg, mhg, rec = es_shard_bloat(f[0], int(f[1]), f[2], tg, hm)
        return (
            f"avg {avg_g:.2f} GiB/shard, {spg:.1f} shards/GiB-heap, "
            f"metadata {mhg:.2f} GiB, recommended {rec} shards"
        )
    if cmd == "ec_rebuild":
        afr = f[4] if len(f) > 4 else 1.5
        ovh, rtb, gbps, nines = ec_rebuild_stats(int(f[0]), int(f[1]), f[2], f[3], afr)
        return (
            f"overhead {ovh:.2f}x, repair read {rtb:.1f} TB, "
            f"bandwidth {gbps:.2f} Gbps, ~{nines:.1f} nines durability"
        )
    if cmd == "hnsw_mem":
        ml = int(f[2]) if len(f) > 2 else 16
        bpe = f[3] if len(f) > 3 else 4.0
        kvg = f[4] if len(f) > 4 else 0.0
        kvm = f[5] if len(f) > 5 else 32.0
        vg, gg, tg, sq8, kve = hnsw_kv_footprint(
            int(f[0]), int(f[1]), ml, bpe, kvg, kvm
        )
        kv_part = f", KV pool {kve:,} entries" if kvg > 0 else ""
        return (
            f"vectors {vg:.2f} GiB + graph {gg:.2f} GiB = {tg:.2f} GiB "
            f"(SQ8 {sq8:.2f} GiB){kv_part}"
        )
    if cmd == "ebs_burst":
        bcap = f[2] if len(f) > 2 else 3000.0
        cred = f[3] if len(f) > 3 else 5_400_000.0
        base, burst, dmin, ref_h, drop = ebs_burst_depletion(f[0], f[1], bcap, cred)
        dep_part = (
            f"depletes in {dmin:.2f} min (post-cliff {drop:.2f}x drop)"
            if math.isfinite(dmin)
            else "sustained (no burst credit drain)"
        )
        return (
            f"base {base:.0f} IOPS, burst {burst:.0f} IOPS, {dep_part}, "
            f"idle refill {ref_h:.2f} h"
        )
    raise KeyError(cmd)


def main(argv):
    if not argv or argv[0] in ("-h", "--help"):
        print(__doc__)
        return 0 if argv else 2
    try:
        print(run(argv[0], argv[1:]))
    except KeyError:
        print(f"unknown command {argv[0]!r}\n{__doc__}")
        return 2
    except (IndexError, ValueError, ZeroDivisionError) as e:
        print(f"bad arguments for {argv[0]}: {e}")
        return 2
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
