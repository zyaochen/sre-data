#!/usr/bin/env python3
"""Reproducible arithmetic for DATA-25: Large-Scale Parallel Distributed Filesystems.

Covers five quantitative SRE models cited in book/25-parallel-fs-metadata-sre.md:
  1. Metadata server (HDFS NameNode / CephFS MDS / Lustre MDT) memory footprint
     across 10M..1B files (Model 1a) and hot-directory lock contention for 1M
     files under single-directory vs sharded/pinned/DNE namespaces (Model 1b).
  2. Small-file metadata amplification vs packed shards (4 KiB..256 MiB): why
     100 GB/s aggregate OST bandwidth collapses below 2 GB/s under unbatched
     small-file random reads on both NVMe and HDD OST pools.
  3. 4,096-GPU AI training mixed workload interference: continuous DataLoader
     reads (24 GB/s) colliding with synchronous 2 TiB checkpoint burst writes
     (30 s and 60 s target windows) across 3-replica, unaligned EC, aligned QoS
     EC, DeepSeek 3FS CRAQ RDMA Direct-I/O, and local NVMe burst-buffer tiers.
  4. Failure-recovery arithmetic: CephFS MDS journal replay backlog vs PyTorch
     NCCL/DataLoader timeout (Model 4a), and Lustre OST failover client
     reconnect & recovery-window eviction cascade (Model 4b).
  5. Illustrative 4,096-GPU training cluster before-vs-after governance summary.

Standard library only. Run directly:
  python3 calc/25.py
  python3 calc/25.py --selftest
  python3 calc/25.py --json
"""

from __future__ import annotations

import json
import math
import sys
from typing import Dict, List


# ---------------------------------------------------------------------------
# Model 1: MDS / NameNode Memory Footprint & Hot-Directory Lock Contention
# ---------------------------------------------------------------------------


def model1_metadata_memory_and_locks() -> Dict[str, object]:
    """Model 1a: In-memory metadata footprint (HDFS NameNode, CephFS MDS, Lustre MDT).
    Model 1b: Single 1M-file directory lock contention vs pinned/DNE sharding.

    Memory assumptions (from public docs/papers):
      - HDFS NameNode: 150 B/inode + 150 B/block = 300 B/file (1-block small file),
        plus 1.35x JVM GC headroom recommended to avoid Full GC pauses.
      - CephFS MDS: ~3.0 KiB (3,072 B) per cached inode + dentry + client caps.
      - Lustre MDT: ~1.5 KiB (1,536 B) per cached inode + LDLM lock slab.
    """
    gib = 1024.0**3
    hdfs_bytes_per_file = 300.0
    hdfs_gc_mult = 1.35
    ceph_bytes_per_inode = 3072.0
    lustre_bytes_per_inode = 1536.0

    scales = [
        ("10M 文件", 10_000_000),
        ("100M 文件", 100_000_000),
        ("500M 文件", 500_000_000),
        ("1B 文件", 1_000_000_000),
    ]
    mem_rows: List[Dict[str, object]] = []
    for label, n_files in scales:
        hdfs_raw_gib = (n_files * hdfs_bytes_per_file) / gib
        hdfs_jvm_gib = hdfs_raw_gib * hdfs_gc_mult
        ceph_full_gib = (n_files * ceph_bytes_per_inode) / gib
        lustre_full_gib = (n_files * lustre_bytes_per_inode) / gib
        mem_rows.append(
            {
                "label": label,
                "n_files": n_files,
                "hdfs_raw_gib": hdfs_raw_gib,
                "hdfs_jvm_gib": hdfs_jvm_gib,
                "ceph_full_gib": ceph_full_gib,
                "lustre_full_gib": lustre_full_gib,
            }
        )

    ceph_limits_gib = [16.0, 64.0, 128.0]
    ceph_cap_rows: List[Dict[str, object]] = []
    for lim in ceph_limits_gib:
        max_inodes = (lim * gib) / ceph_bytes_per_inode
        working_set_100m_ratio = 100_000_000.0 / max_inodes
        ceph_cap_rows.append(
            {
                "limit_gib": lim,
                "max_inodes_m": max_inodes / 1e6,
                "working_set_100m_ratio": working_set_100m_ratio,
                "triggers_cap_recall": working_set_100m_ratio > 0.95,
            }
        )

    # Model 1b: Hot-directory lock contention for 1,000,000 files & 4,096 workers
    # Demand: 4,096 DataLoader workers * 20 metadata ops/s = 81,920 ops/s.
    # Single-dir shared read-only stat ceiling: 25,000 ops/s.
    # Single-dir mixed create/stat (exclusive dir lock + 0.4 ms cap/LDLM revoke): 2,500 ops/s.
    n_dir_files = 1_000_000
    n_workers = 4096
    ops_per_worker = 20.0
    total_demand_ops = n_workers * ops_per_worker  # 81,920 ops/s
    s_read_single = 25_000.0
    s_mixed_single = 2_500.0

    # (label, active_mdts_or_ranks, scaling_eff, extra_rpc_cross_mdt)
    topologies = [
        ("单目录单 MDS", 1, 1.00, 0.0),
        ("4 MDT DNE 条带目录", 4, 0.88, 1.2),
        ("16 固定子树 Pin / DNE", 16, 0.85, 1.0),
        ("64 桶哈希分片 × 16 MDS", 16, 0.92, 0.0),
    ]
    lock_rows: List[Dict[str, object]] = []
    for label, ranks, eff, extra_rpc in topologies:
        cap_read = ranks * s_read_single * eff
        cap_mixed = ranks * s_mixed_single * eff
        ov_read = total_demand_ops / cap_read
        ov_mixed = total_demand_ops / cap_mixed
        ls_read_s = n_dir_files / cap_read
        ls_mixed_s = n_dir_files / cap_mixed
        lock_rows.append(
            {
                "label": label,
                "ranks": ranks,
                "scale_eff": eff,
                "cap_read_ops": cap_read,
                "cap_mixed_ops": cap_mixed,
                "overload_read_x": ov_read,
                "overload_mixed_x": ov_mixed,
                "ls_read_s": ls_read_s,
                "ls_mixed_s": ls_mixed_s,
                "extra_rpc_cross_mdt": extra_rpc,
            }
        )

    return {
        "hdfs_bytes_per_file": hdfs_bytes_per_file,
        "hdfs_gc_mult": hdfs_gc_mult,
        "ceph_bytes_per_inode": ceph_bytes_per_inode,
        "lustre_bytes_per_inode": lustre_bytes_per_inode,
        "mem_rows": mem_rows,
        "ceph_cap_rows": ceph_cap_rows,
        "n_dir_files": n_dir_files,
        "total_demand_ops": total_demand_ops,
        "lock_rows": lock_rows,
    }


# ---------------------------------------------------------------------------
# Model 2: Small-File Metadata Amplification vs Packed Shards
# ---------------------------------------------------------------------------


def model2_small_file_amplification() -> Dict[str, object]:
    """Why 100 GB/s aggregate OST bandwidth collapses to < 2 GB/s on small files.

    Cluster baseline:
      - Aggregate OST streaming bandwidth: B_agg = 100.0 GB/s (decimal, 10^9 B/s).
      - Active MDS cluster RPC ceiling:    R_mds = 80,000 RPC/s (4 active MDTs * 20k/s).
      - Cold-cache POSIX metadata RPCs/file: r_meta = 4 (lookup + open + getattr + close).
      - NVMe OST random IOPS ceiling:      I_nvme = 800,000 IOPS (40 OSTs * 20k IOPS).
      - HDD OST random IOPS ceiling:       I_hdd  =  40,000 IOPS (40 OSTs * 1k RAID IOPS).
      - Max streaming data RPC block size: 1 MiB (1,048,576 B) -> r_io(S) = ceil(S / 1 MiB).
      - Dataset: 100,000,000 (100M) training samples.
    """
    b_agg_gbs = 100.0
    r_mds = 80_000.0
    r_meta = 4.0
    i_nvme = 800_000.0
    i_hdd = 40_000.0
    io_block = 1024.0 * 1024.0
    n_samples = 100_000_000

    cases = [
        ("4 KiB 裸小文件", 4 * 1024, "raw"),
        ("16 KiB 裸小文件", 16 * 1024, "raw"),
        ("64 KiB 裸小文件", 64 * 1024, "raw"),
        ("256 KiB 中小文件", 256 * 1024, "raw"),
        ("4 MiB 迷你分片", 4 * 1024 * 1024, "shard"),
        ("64 MiB WebDataset 分片", 64 * 1024 * 1024, "shard"),
        ("256 MiB Parquet/TAR 分片", 256 * 1024 * 1024, "shard"),
    ]

    rows: List[Dict[str, object]] = []
    for label, sz_b, kind in cases:
        r_io = float(math.ceil(sz_b / io_block))
        meta_rpc_ratio_pct = 100.0 * r_meta / (r_meta + r_io)

        b_mds_gbs = (r_mds / r_meta) * sz_b / 1e9
        b_nvme_iops_gbs = (i_nvme / r_io) * sz_b / 1e9
        b_hdd_iops_gbs = (i_hdd / r_io) * sz_b / 1e9

        b_eff_nvme = min(b_agg_gbs, b_mds_gbs, b_nvme_iops_gbs)
        b_eff_hdd = min(b_agg_gbs, b_mds_gbs, b_hdd_iops_gbs)

        if b_eff_nvme == b_mds_gbs:
            bottleneck_nvme = "MDS_RPC"
        elif b_eff_nvme == b_nvme_iops_gbs:
            bottleneck_nvme = "NVMe_IOPS"
        else:
            bottleneck_nvme = "OST_BW"

        if b_eff_hdd == b_mds_gbs:
            bottleneck_hdd = "MDS_RPC"
        elif b_eff_hdd == b_hdd_iops_gbs:
            bottleneck_hdd = "HDD_IOPS"
        else:
            bottleneck_hdd = "OST_BW"

        # 100M * 16 KiB = 1.64 TB logical for packed shards; 100M * sz_b for raw files
        dataset_tb = (
            (n_samples * 16 * 1024) / 1e12 if kind == "shard" else (n_samples * sz_b) / 1e12
        )
        scan_s_nvme = (dataset_tb * 1000.0) / b_eff_nvme
        file_count = int(math.ceil((n_samples * 16 * 1024) / sz_b)) if kind == "shard" else n_samples

        rows.append(
            {
                "label": label,
                "size_bytes": sz_b,
                "kind": kind,
                "r_meta": r_meta,
                "r_io": r_io,
                "meta_rpc_ratio_pct": meta_rpc_ratio_pct,
                "b_mds_gbs": b_mds_gbs,
                "b_nvme_iops_gbs": b_nvme_iops_gbs,
                "b_hdd_iops_gbs": b_hdd_iops_gbs,
                "b_eff_nvme_gbs": b_eff_nvme,
                "util_nvme_pct": 100.0 * b_eff_nvme / b_agg_gbs,
                "bottleneck_nvme": bottleneck_nvme,
                "b_eff_hdd_gbs": b_eff_hdd,
                "bottleneck_hdd": bottleneck_hdd,
                "dataset_tb": dataset_tb,
                "scan_min_nvme": scan_s_nvme / 60.0,
                "file_count": file_count,
            }
        )

    return {
        "b_agg_gbs": b_agg_gbs,
        "r_mds": r_mds,
        "r_meta": r_meta,
        "i_nvme": i_nvme,
        "i_hdd": i_hdd,
        "n_samples": n_samples,
        "rows": rows,
    }


# ---------------------------------------------------------------------------
# Model 3: 4,096-GPU Mixed Workload Interference (DataLoader + 2 TiB Checkpoint)
# ---------------------------------------------------------------------------


def model3_mixed_workload_interference() -> Dict[str, object]:
    """4,096-GPU (512 nodes) cluster: continuous DataLoader reads + 2 TiB Checkpoint burst.

    Evaluates both 30 s burst target (73.30 GB/s logical) and 60 s target (36.65 GB/s logical).
    """
    n_gpus = 4096
    n_nodes = 512
    v_ckpt_tib = 2.0
    v_ckpt_gib = v_ckpt_tib * 1024.0  # 2,048 GiB
    v_ckpt_gb = (v_ckpt_gib * (1024.0**3)) / 1e9  # 2,199.023 GB
    b_dl_demand = 24.0  # GB/s steady DataLoader read
    b_media_shared = 120.0  # GB/s raw NVMe media on shared FS
    target_30s_gbs = v_ckpt_gb / 30.0  # 73.30 GB/s
    target_60s_gbs = v_ckpt_gb / 60.0  # 36.65 GB/s
    ckpt_interval_s = 1800.0  # 30 min cadence

    def eval_fifo(target_w_gbs: float, wa: float, media_gbs: float, flush_s: float) -> Dict[str, float]:
        raw_w = target_w_gbs * wa
        tot_raw = raw_w + b_dl_demand
        ov = tot_raw / media_gbs
        if ov > 1.0:
            act_raw_w = media_gbs * (raw_w / tot_raw)
            act_dl = media_gbs * (b_dl_demand / tot_raw)
        else:
            act_raw_w = raw_w
            act_dl = b_dl_demand
        log_w = act_raw_w / wa
        stall_s = (v_ckpt_gb / log_w) + flush_s
        starve_pct = max(0.0, 100.0 * (1.0 - act_dl / b_dl_demand))
        waste_pct = 100.0 * stall_s / ckpt_interval_s
        return {
            "overload_x": ov,
            "logical_write_gbs": log_w,
            "dl_read_gbs": act_dl,
            "dl_starve_pct": starve_pct,
            "gpu_stall_s": stall_s,
            "gpu_waste_pct": waste_pct,
            "wasted_gpu_h_per_h": n_gpus * (waste_pct / 100.0),
        }

    def eval_qos(target_w_gbs: float, wa: float, media_gbs: float, flush_s: float) -> Dict[str, float]:
        rem_raw = media_gbs - b_dl_demand
        cap_log_w = rem_raw / wa
        log_w = min(target_w_gbs, cap_log_w)
        ov = (b_dl_demand + target_w_gbs * wa) / media_gbs
        stall_s = (v_ckpt_gb / log_w) + flush_s
        waste_pct = 100.0 * stall_s / ckpt_interval_s
        return {
            "overload_x": ov,
            "logical_write_gbs": log_w,
            "dl_read_gbs": b_dl_demand,
            "dl_starve_pct": 0.0,
            "gpu_stall_s": stall_s,
            "gpu_waste_pct": waste_pct,
            "wasted_gpu_h_per_h": n_gpus * (waste_pct / 100.0),
        }

    rows: List[Dict[str, object]] = []

    # 1. Shared 3-replica Lustre/CephFS without QoS (WA=3.0, dirty-page flush tail 12 s)
    rows.append(
        {
            "label": "共享池 3 副本无 QoS",
            "wa": 3.0,
            "flush_stall_s": 12.0,
            "w30": eval_fifo(target_30s_gbs, 3.0, b_media_shared, 12.0),
            "w60": eval_fifo(target_60s_gbs, 3.0, b_media_shared, 12.0),
        }
    )

    # 2. Shared unaligned RAID-6 / RS(8+2) partial-stripe RMW (WA=2.5, flush tail 10 s)
    rows.append(
        {
            "label": "共享池非对齐条带 EC/RAID6",
            "wa": 2.5,
            "flush_stall_s": 10.0,
            "w30": eval_fifo(target_30s_gbs, 2.5, b_media_shared, 10.0),
            "w60": eval_fifo(target_60s_gbs, 2.5, b_media_shared, 10.0),
        }
    )

    # 3. Shared aligned RS(8+2) (WA=1.25) + QoS reserving 24 GB/s DataLoader (flush 6 s)
    rows.append(
        {
            "label": "对齐条带 RS(8+2) + QoS 预留读",
            "wa": 1.25,
            "flush_stall_s": 6.0,
            "w30": eval_qos(target_30s_gbs, 1.25, b_media_shared, 6.0),
            "w60": eval_qos(target_60s_gbs, 1.25, b_media_shared, 6.0),
        }
    )

    # 4. DeepSeek 3FS style RDMA + NVMe Direct I/O + CRAQ 3-replica (240 GB/s raw NVMe, 0 s flush)
    rows.append(
        {
            "label": "3FS 架构（CRAQ+RDMA+Direct I/O）",
            "wa": 3.0,
            "flush_stall_s": 0.0,
            "w30": eval_qos(target_30s_gbs, 3.0, 240.0, 0.0),
            "w60": eval_qos(target_60s_gbs, 3.0, 240.0, 0.0),
        }
    )

    # 5. Local NVMe Burst Buffer (512 nodes * 3.0 GB/s = 1,536 GB/s) + Async Stage-Out @ 24 GB/s
    local_bw = n_nodes * 3.0  # 1,536.0 GB/s
    sync_s = v_ckpt_gb / local_bw  # 1.43 s
    waste_bb = 100.0 * sync_s / ckpt_interval_s
    bb_metric = {
        "overload_x": (b_dl_demand + 24.0 * 1.25) / b_media_shared,
        "logical_write_gbs": local_bw,
        "dl_read_gbs": b_dl_demand,
        "dl_starve_pct": 0.0,
        "gpu_stall_s": sync_s,
        "gpu_waste_pct": waste_bb,
        "wasted_gpu_h_per_h": n_gpus * (waste_bb / 100.0),
        "async_stage_s": v_ckpt_gb / 24.0,
    }
    rows.append(
        {
            "label": "本地 NVMe Burst Buffer + 异步回刷",
            "wa": 1.0,
            "flush_stall_s": 0.0,
            "w30": bb_metric,
            "w60": bb_metric,
        }
    )

    return {
        "n_gpus": n_gpus,
        "n_nodes": n_nodes,
        "v_ckpt_tib": v_ckpt_tib,
        "v_ckpt_gib": v_ckpt_gib,
        "v_ckpt_gb": v_ckpt_gb,
        "target_30s_gbs": target_30s_gbs,
        "target_60s_gbs": target_60s_gbs,
        "b_dl_demand": b_dl_demand,
        "b_media_shared": b_media_shared,
        "ckpt_interval_s": ckpt_interval_s,
        "rows": rows,
    }


# ---------------------------------------------------------------------------
# Model 4: Failure Recovery — MDS Journal Replay & Lustre OST Eviction Cascade
# ---------------------------------------------------------------------------


def model4_failure_recovery() -> Dict[str, object]:
    """Model 4a: CephFS MDS failover & journal replay duration vs 180 s training timeout.
    Model 4b: Lustre OST failover client reconnect & recovery-window eviction cascade.
    """
    seg_mib = 4.0
    t_detect_s = 15.0
    r_replay_mibs = 40.0
    t_reconn_s = 20.0
    nccl_timeout_s = 180.0

    mds_cases = [
        ("Standby-Replay 热备（默认 128 段）", 128, True),
        ("冷备接管（健康 128 段 / 512 MiB）", 128, False),
        ("冷备接管（轻度积压 512 段 / 2 GiB）", 512, False),
        ("冷备接管（重度积压 2,048 段 / 8 GiB）", 2048, False),
        ("冷备接管（失控积压 4,096 段 / 16 GiB）", 4096, False),
    ]
    mds_rows: List[Dict[str, object]] = []
    for label, segs, hot_replay in mds_cases:
        journal_mib = segs * seg_mib
        replay_s = 1.0 if hot_replay else (journal_mib / r_replay_mibs)
        total_freeze_s = t_detect_s + replay_s + t_reconn_s
        mds_rows.append(
            {
                "label": label,
                "segments": segs,
                "journal_mib": journal_mib,
                "hot_replay": hot_replay,
                "replay_s": replay_s,
                "total_freeze_s": total_freeze_s,
                "exceeds_180s_timeout": total_freeze_s > nccl_timeout_s,
            }
        )

    reconn_rate = 25.0  # clients/s
    rec_soft_s = 200.0
    rec_hard_s = 300.0
    client_counts = [512, 2048, 4096, 8192]
    ost_rows: List[Dict[str, object]] = []
    for n_cli in client_counts:
        needed_s = n_cli / reconn_rate
        max_recovered = int(rec_hard_s * reconn_rate)
        evicted = max(0, n_cli - max_recovered)
        evict_pct = 100.0 * evicted / n_cli
        if needed_s <= rec_soft_s:
            status = "SAFE"
        elif needed_s <= rec_hard_s:
            status = "EXTENDED_WINDOW"
        else:
            status = f"EVICTED({evicted})"
        ost_rows.append(
            {
                "clients": n_cli,
                "needed_s": needed_s,
                "evicted_clients": evicted,
                "evict_pct": evict_pct,
                "status": status,
            }
        )

    return {
        "t_detect_s": t_detect_s,
        "r_replay_mibs": r_replay_mibs,
        "t_reconn_s": t_reconn_s,
        "nccl_timeout_s": nccl_timeout_s,
        "mds_rows": mds_rows,
        "reconn_rate": reconn_rate,
        "rec_soft_s": rec_soft_s,
        "rec_hard_s": rec_hard_s,
        "ost_rows": ost_rows,
    }


# ---------------------------------------------------------------------------
# Model 5: Composite 4,096-GPU Cluster Governance Summary
# ---------------------------------------------------------------------------


def model5_composite_summary(
    m1: Dict[str, object],
    m2: Dict[str, object],
    m3: Dict[str, object],
    m4: Dict[str, object],
) -> Dict[str, object]:
    """Before-vs-after composite governance metrics for a 4,096-GPU AI cluster."""
    m1_before = m1["lock_rows"][0]  # single dir mixed: 32.77x overload, 400 s
    m1_after = m1["lock_rows"][3]   # 64-bucket x 16 MDS read: 0.22x, 2.72 s
    m2_before = m2["rows"][2]       # 64 KiB raw -> 1.31 GB/s
    m2_after = m2["rows"][5]        # 64 MiB shard -> 100.00 GB/s
    m3_before = m3["rows"][0]["w30"]  # 72.98 s stall, 50.8% DL starvation
    m3_after = m3["rows"][4]["w30"]   # 1.43 s stall, 0.0% DL starvation
    m4_before = m4["mds_rows"][3]     # 239.8 s freeze (>180 s kills job)
    m4_after = m4["mds_rows"][0]      # 36.0 s freeze

    return {
        "m1_before_overload_x": m1_before["overload_mixed_x"],
        "m1_after_overload_x": m1_after["overload_read_x"],
        "m1_before_ls_s": m1_before["ls_mixed_s"],
        "m1_after_ls_s": m1_after["ls_read_s"],
        "m2_before_bw_gbs": m2_before["b_eff_nvme_gbs"],
        "m2_after_bw_gbs": m2_after["b_eff_nvme_gbs"],
        "m2_speedup_x": m2_after["b_eff_nvme_gbs"] / m2_before["b_eff_nvme_gbs"],
        "m3_before_stall_s": m3_before["gpu_stall_s"],
        "m3_after_stall_s": m3_after["gpu_stall_s"],
        "m3_stall_reduction_x": m3_before["gpu_stall_s"] / m3_after["gpu_stall_s"],
        "m3_before_dl_starve_pct": m3_before["dl_starve_pct"],
        "m3_after_dl_starve_pct": m3_after["dl_starve_pct"],
        "m4_before_freeze_s": m4_before["total_freeze_s"],
        "m4_after_freeze_s": m4_after["total_freeze_s"],
    }


# ---------------------------------------------------------------------------
# Pretty Printer & Self-Test
# ---------------------------------------------------------------------------


def print_report() -> None:
    m1 = model1_metadata_memory_and_locks()
    m2 = model2_small_file_amplification()
    m3 = model3_mixed_workload_interference()
    m4 = model4_failure_recovery()
    m5 = model5_composite_summary(m1, m2, m3, m4)

    print("=== MODEL 1a: Metadata Memory Footprint (HDFS 300 B/file * 1.35 GC, CephFS 3 KiB, Lustre 1.5 KiB) ===")
    for r in m1["mem_rows"]:
        print(
            f"  {r['label']:10s} | HDFS raw={r['hdfs_raw_gib']:7.2f} GiB (JVM={r['hdfs_jvm_gib']:7.2f} GiB) | "
            f"CephFS full={r['ceph_full_gib']:8.2f} GiB | Lustre full={r['lustre_full_gib']:8.2f} GiB"
        )
    print("  --- CephFS mds_cache_memory_limit Capacity vs 100M Active Files ---")
    for r in m1["ceph_cap_rows"]:
        flag = "CAP_RECALL_STORM" if r["triggers_cap_recall"] else "OK"
        print(
            f"  limit={r['limit_gib']:5.0f} GiB | max_inodes={r['max_inodes_m']:6.2f}M | "
            f"100M_ratio={r['working_set_100m_ratio']:5.2f}x | {flag}"
        )

    print("\n=== MODEL 1b: Hot-Directory Lock Contention (1,000,000 files, 4,096 workers = 81,920 ops/s demand) ===")
    for r in m1["lock_rows"]:
        print(
            f"  {r['label']:24s} | read_cap={r['cap_read_ops']:8.0f}/s (ov={r['overload_read_x']:4.2f}x, ls={r['ls_read_s']:5.2f} s) | "
            f"mix_cap={r['cap_mixed_ops']:7.0f}/s (ov={r['overload_mixed_x']:5.2f}x, ls={r['ls_mixed_s']:6.2f} s)"
        )

    print("\n=== MODEL 2: Small-File Amplification vs Packed Shards (B_agg=100 GB/s, R_mds=80k RPC/s, 4 meta RPC/file) ===")
    for r in m2["rows"]:
        print(
            f"  {r['label']:24s} | meta_ratio={r['meta_rpc_ratio_pct']:5.1f}% | "
            f"NVMe_eff={r['b_eff_nvme_gbs']:6.2f} GB/s ({r['util_nvme_pct']:5.1f}%, {r['bottleneck_nvme']:9s}) | "
            f"HDD_eff={r['b_eff_hdd_gbs']:6.2f} GB/s ({r['bottleneck_hdd']:8s}) | "
            f"scan={r['scan_min_nvme']:6.2f} min ({r['dataset_tb']:.2f} TB)"
        )

    print(
        f"\n=== MODEL 3: 4,096-GPU Mixed Workload (DataLoader 24 GB/s + 2 TiB = {m3['v_ckpt_gb']:.2f} GB Checkpoint) ==="
    )
    print(f"  Burst targets: 30 s = {m3['target_30s_gbs']:.2f} GB/s logical | 60 s = {m3['target_60s_gbs']:.2f} GB/s logical")
    for r in m3["rows"]:
        w30, w60 = r["w30"], r["w60"]
        print(
            f"  {r['label']:34s} | WA={r['wa']:4.2f}x | "
            f"@30s: W={w30['logical_write_gbs']:7.2f} GB/s, DL={w30['dl_read_gbs']:5.2f} GB/s (starve={w30['dl_starve_pct']:4.1f}%), stall={w30['gpu_stall_s']:5.2f} s ({w30['gpu_waste_pct']:4.2f}%) | "
            f"@60s: DL={w60['dl_read_gbs']:5.2f} GB/s (starve={w60['dl_starve_pct']:4.1f}%), stall={w60['gpu_stall_s']:5.2f} s"
        )

    print("\n=== MODEL 4a: CephFS MDS Failover & Journal Replay (detect=15 s, replay=40 MiB/s, reconn=20 s, timeout=180 s) ===")
    for r in m4["mds_rows"]:
        st = "KILLS_TRAINING" if r["exceeds_180s_timeout"] else "SURVIVES"
        print(
            f"  {r['label']:38s} | journal={r['journal_mib']:7.0f} MiB | "
            f"replay={r['replay_s']:6.1f} s | total_freeze={r['total_freeze_s']:6.1f} s | {st}"
        )

    print("\n=== MODEL 4b: Lustre OST Failover Client Reconnect & Eviction (rate=25 cli/s, soft=200 s, hard=300 s) ===")
    for r in m4["ost_rows"]:
        print(
            f"  clients={r['clients']:5d} | needed={r['needed_s']:6.1f} s | "
            f"evicted={r['evicted_clients']:4d} ({r['evict_pct']:4.1f}%) | {r['status']}"
        )

    print("\n=== MODEL 5: Composite 4,096-GPU Cluster Governance Before vs After ===")
    print(
        f"  Hot dir overload / ls 1M : {m5['m1_before_overload_x']:.2f}x ({m5['m1_before_ls_s']:.1f} s) -> "
        f"{m5['m1_after_overload_x']:.2f}x ({m5['m1_after_ls_s']:.2f} s)"
    )
    print(
        f"  64 KiB -> 64 MiB shard BW: {m5['m2_before_bw_gbs']:.2f} GB/s -> {m5['m2_after_bw_gbs']:.2f} GB/s "
        f"({m5['m2_speedup_x']:.1f}x speedup)"
    )
    print(
        f"  2 TiB Checkpoint stall   : {m5['m3_before_stall_s']:.2f} s (DL starve {m5['m3_before_dl_starve_pct']:.1f}%) -> "
        f"{m5['m3_after_stall_s']:.2f} s (DL starve {m5['m3_after_dl_starve_pct']:.1f}%, {m5['m3_stall_reduction_x']:.1f}x faster)"
    )
    print(
        f"  MDS failover POSIX freeze: {m5['m4_before_freeze_s']:.1f} s (kills job) -> {m5['m4_after_freeze_s']:.1f} s (survives)"
    )


def selftest() -> None:
    m1 = model1_metadata_memory_and_locks()
    assert abs(m1["mem_rows"][1]["hdfs_raw_gib"] - 27.94) < 0.05
    assert abs(m1["mem_rows"][3]["hdfs_jvm_gib"] - 377.19) < 0.1
    assert abs(m1["ceph_cap_rows"][2]["max_inodes_m"] - 44.74) < 0.05
    assert m1["lock_rows"][0]["overload_mixed_x"] > 30.0
    assert abs(m1["lock_rows"][0]["ls_mixed_s"] - 400.0) < 0.1
    assert m1["lock_rows"][3]["overload_read_x"] < 0.25

    m2 = model2_small_file_amplification()
    assert m2["rows"][0]["b_eff_nvme_gbs"] < 0.10
    assert m2["rows"][2]["b_eff_nvme_gbs"] < 2.00
    assert abs(m2["rows"][5]["b_eff_nvme_gbs"] - 100.0) < 0.01
    assert abs(m2["rows"][6]["b_eff_nvme_gbs"] - 100.0) < 0.01

    m3 = model3_mixed_workload_interference()
    assert m3["rows"][0]["w30"]["dl_starve_pct"] > 50.0
    assert m3["rows"][0]["w30"]["gpu_stall_s"] > 70.0
    assert m3["rows"][3]["flush_stall_s"] == 0.0
    assert m3["rows"][4]["w30"]["gpu_stall_s"] < 2.0
    assert m3["rows"][4]["w30"]["dl_starve_pct"] == 0.0

    m4 = model4_failure_recovery()
    assert m4["mds_rows"][0]["exceeds_180s_timeout"] is False
    assert m4["mds_rows"][3]["exceeds_180s_timeout"] is True
    assert m4["ost_rows"][0]["evicted_clients"] == 0
    assert m4["ost_rows"][3]["evicted_clients"] == 692

    m5 = model5_composite_summary(m1, m2, m3, m4)
    assert m5["m2_speedup_x"] > 75.0
    assert m5["m3_stall_reduction_x"] > 50.0
    print("calc/25.py selftest: ALL PASS")


if __name__ == "__main__":
    if "--selftest" in sys.argv:
        selftest()
    elif "--json" in sys.argv:
        m1 = model1_metadata_memory_and_locks()
        m2 = model2_small_file_amplification()
        m3 = model3_mixed_workload_interference()
        m4 = model4_failure_recovery()
        m5 = model5_composite_summary(m1, m2, m3, m4)
        payload = {
            "chapter": "DATA-25",
            "model1_metadata_memory_and_locks": m1,
            "model2_small_file_amplification": m2,
            "model3_mixed_workload_interference": m3,
            "model4_failure_recovery": m4,
            "model5_composite_summary": m5,
        }
        print(json.dumps(payload, ensure_ascii=False, indent=2))
    else:
        print_report()
