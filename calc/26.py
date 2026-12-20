#!/usr/bin/env python3
"""Reproducible arithmetic for DATA-26: Major DB Version Upgrades & Cloud Block Storage Burst Cliffs.

Covers four quantitative SRE models cited in book/26-major-db-upgrade-cloud-disk-burst.md:
  1. Major database upgrade downtime & rollback asymmetry (Model 1): compares
     pg_upgrade --copy, pg_upgrade --link, MySQL 5.7 -> 8.0 in-place data
     dictionary migration, logical replication cutover without reverse sync,
     and logical replication cutover with pre-wired reverse replication on a
     4 TiB (4,096 GiB) production database (80,000 objects, 6,000 TPS).
  2. Logical replication full-copy WAL slot accumulation (Model 2a) and
     incremental catch-up convergence (Model 2b): quantifies WAL retention
     against max_slot_wal_keep_size (512 GiB) across 80/160/320 MiB/s table
     copy vs physical2logical (physical standby LSN cutover + local pg_upgrade,
     or PG 17+ same-version pg_createsubscriber), plus single-worker vs
     4-way parallel apply vs REPLICA IDENTITY FULL divergence.
  3. Cloud block storage burst credit depletion & latency cliff (Model 3):
     AWS EBS gp2 5.4M I/O credit bucket depletion & idle refill across
     100..1,000 GiB volumes (Model 3a), post-exhaustion M/M/1 & saturated
     queue latency cliff on 500 GiB gp2 (Model 3b), and EC2 Nitro instance-
     level EBS-optimized 30-min/24h burst cliff on r6i.xlarge / r6i.2xlarge
     vs r6i.8xlarge (Model 3c).
  4. Upgrade x cloud disk double-resonance I/O budget (Model 4a) and AWS
     US-East-1 list-price monthly cost break-even across gp2, gp3, and io2
     (Model 4b).

Standard library only. Run directly:
  python3 calc/26.py
  python3 calc/26.py --selftest
  python3 calc/26.py --json
"""

from __future__ import annotations

import json
import math
import sys

# ---------------------------------------------------------------------------
# Model 1: In-Place Upgrade vs Logical Replication Cutover & Rollback Asymmetry
# ---------------------------------------------------------------------------


def model1_upgrade_downtime_and_rollback() -> dict[str, object]:
    """Model 1: 4 TiB (4,096 GiB) primary, 80,000 objects, 6,000 TPS, rollback triggered at T+30 min."""
    db_gib = 4096.0
    db_mib = db_gib * 1024.0  # 4,194,304 MiB
    n_objects = 80_000
    tps = 6_000.0
    rollback_trigger_min = 30.0
    copy_rate_mibs = 400.0
    restore_rate_mibs = 400.0

    # Baseline physical copy / restore duration for 4 TiB at 400 MiB/s
    full_copy_s = db_mib / copy_rate_mibs  # 10,485.76 s (174.76 min)
    snap_restore_min = (db_mib / restore_rate_mibs) / 60.0  # 174.76 min
    post_cutover_tx = tps * (rollback_trigger_min * 60.0)  # 10,800,000 tx

    # 1) pg_upgrade --copy
    pg_copy_stop_s = 45.0
    pg_copy_cat_s = n_objects / 800.0  # 100.0 s
    pg_copy_data_s = full_copy_s
    pg_copy_rsync_s = 180.0
    pg_copy_analyze_s = 90.0
    pg_copy_down_s = (
        pg_copy_stop_s
        + pg_copy_cat_s
        + pg_copy_data_s
        + pg_copy_rsync_s
        + pg_copy_analyze_s
    )

    # 2) pg_upgrade --link (hardlink in-place; irreversible after new cluster starts)
    pg_link_data_s = 25.0
    pg_link_down_s = (
        pg_copy_stop_s
        + pg_copy_cat_s
        + pg_link_data_s
        + pg_copy_rsync_s
        + pg_copy_analyze_s
    )

    # 3) MySQL 5.7 -> 8.0 in-place (InnoDB clean shutdown + data dictionary upgrade; no in-place downgrade)
    mysql_shutdown_s = 180.0
    mysql_dd_s = n_objects / 150.0  # 533.33 s
    mysql_sys_s = 120.0
    mysql_down_s = mysql_shutdown_s + mysql_dd_s + mysql_sys_s

    # 4) Logical replication cutover WITHOUT reverse replication
    # Freeze = final LSN drain (1.5 s) + sequence setval (1.2 s) + promote & PgBouncer RESUME (1.8 s)
    logical_freeze_s = 1.5 + 1.2 + 1.8  # 4.5 s

    # 5) Logical replication cutover WITH pre-wired reverse replication
    reverse_rollback_s = 8.0

    rows: list[dict[str, object]] = [
        {
            "strategy": "pg_upgrade --copy 原地拷贝",
            "planned_downtime_s": pg_copy_down_s,
            "planned_downtime_min": pg_copy_down_s / 60.0,
            "in_place_reversible": True,
            "rollback_rto_min": 3.0,
            "rollback_rpo_min": rollback_trigger_min,
            "lost_tx_at_t30": post_cutover_tx,
            "note": "旧目录保留但新版本写入无法回放至旧主，T+30 min 回退仍丢 30 min 新写",
        },
        {
            "strategy": "pg_upgrade --link 原地硬链",
            "planned_downtime_s": pg_link_down_s,
            "planned_downtime_min": pg_link_down_s / 60.0,
            "in_place_reversible": False,
            "rollback_rto_min": snap_restore_min,
            "rollback_rpo_min": rollback_trigger_min,
            "lost_tx_at_t30": post_cutover_tx,
            "note": "启动新库即改写共享硬链页，T+30 min 回退被迫全量恢复物理快照",
        },
        {
            "strategy": "MySQL 5.7→8.0 原地数据字典迁移",
            "planned_downtime_s": mysql_down_s,
            "planned_downtime_min": mysql_down_s / 60.0,
            "in_place_reversible": False,
            "rollback_rto_min": snap_restore_min,
            "rollback_rpo_min": rollback_trigger_min,
            "lost_tx_at_t30": post_cutover_tx,
            "note": "数据字典迁移不可原地降级，回退只能恢复升级前快照并承受 RPO 损失",
        },
        {
            "strategy": "逻辑复制切流（无反向同步）",
            "planned_downtime_s": logical_freeze_s,
            "planned_downtime_min": logical_freeze_s / 60.0,
            "in_place_reversible": False,
            "rollback_rto_min": 2.0,
            "rollback_rpo_min": rollback_trigger_min,
            "lost_tx_at_t30": post_cutover_tx,
            "note": "旧主仍在线可 2 min 切回，但缺少反向同步仍丢失切流后 30 min 写入",
        },
        {
            "strategy": "逻辑复制切流 + 反向同步（PgBouncer PAUSE）",
            "planned_downtime_s": logical_freeze_s,
            "planned_downtime_min": logical_freeze_s / 60.0,
            "in_place_reversible": True,
            "rollback_rto_min": reverse_rollback_s / 60.0,
            "rollback_rpo_min": 0.0,
            "lost_tx_at_t30": 0.0,
            "note": "切流后即建立反向逻辑订阅，T+30 min 可 8 s 零丢数回滚（RPO=0）",
        },
    ]

    return {
        "db_gib": db_gib,
        "n_objects": n_objects,
        "tps": tps,
        "rollback_trigger_min": rollback_trigger_min,
        "copy_rate_mibs": copy_rate_mibs,
        "snap_restore_min": snap_restore_min,
        "rows": rows,
    }


# ---------------------------------------------------------------------------
# Model 2: Logical Replication WAL Slot Retention & Incremental Catch-Up
# ---------------------------------------------------------------------------


def model2_logical_replication_catchup() -> dict[str, object]:
    """Model 2a: Full-copy WAL retention vs max_slot_wal_keep_size (512 GiB).
    Model 2b: Incremental catch-up convergence (single vs parallel vs no-PK FULL).
    """
    db_gib = 4096.0
    db_mib = db_gib * 1024.0
    wal_rate_mibs = 25.0  # 87.9 GiB/h steady WAL generation on primary
    wal_low_mibs = 12.5  # 43.9 GiB/h off-peak night WAL generation
    wal_cap_gib = 512.0

    # Model 2a: Initial sync methods
    # (label, mode, copy_rate_mibs_or_none, fixed_prep_s_or_none)
    init_cases = [
        ("copy_data 限速 80 MiB/s", "copy", 80.0, None),
        ("copy_data 限速 160 MiB/s", "copy", 160.0, None),
        ("copy_data 高速 320 MiB/s", "copy", 320.0, None),
        ("physical2logical（物理备库转逻辑）", "p2l", None, 900.0),
    ]
    slot_rows: list[dict[str, object]] = []
    for label, mode, rate, fixed_s in init_cases:
        dur_s = (
            (db_mib / rate)
            if mode == "copy" and rate is not None
            else float(fixed_s or 0.0)
        )
        dur_h = dur_s / 3600.0
        wal_gib = (wal_rate_mibs * dur_s) / 1024.0
        wal_low_gib = (wal_low_mibs * dur_s) / 1024.0
        cap_ratio = wal_gib / wal_cap_gib
        invalidated = wal_gib > wal_cap_gib
        slot_rows.append(
            {
                "label": label,
                "mode": mode,
                "copy_rate_mibs": rate if rate is not None else 0.0,
                "duration_s": dur_s,
                "duration_h": dur_h,
                "wal_retained_gib": wal_gib,
                "wal_low_retained_gib": wal_low_gib,
                "cap_ratio": cap_ratio,
                "slot_invalidated": invalidated,
                "status": "SLOT_INVALIDATED" if invalidated else "SAFE",
            }
        )

    # Model 2b: Incremental catch-up convergence after backlog is created
    # (label, backlog_gib, primary_wal_mibs, apply_mibs)
    catchup_cases = [
        ("单 Apply 线程（平峰 25 MiB/s，320 GiB 积压）", 320.0, 25.0, 30.0),
        ("单 Apply 线程（高峰 35 MiB/s，320 GiB 积压）", 320.0, 35.0, 30.0),
        ("4 路并行订阅 + parallel streaming（320 GiB）", 320.0, 25.0, 95.0),
        (
            "physical2logical 22 GiB + 4 路并行订阅",
            slot_rows[3]["wal_retained_gib"],
            25.0,
            95.0,
        ),
        ("无主键表 REPLICA IDENTITY FULL（行扫退化）", 320.0, 25.0, 0.10),
    ]
    catchup_rows: list[dict[str, object]] = []
    for label, backlog_gib, p_wal, app_rate in catchup_cases:
        net_drain = app_rate - p_wal
        if net_drain > 0.0:
            catchup_s = (backlog_gib * 1024.0) / net_drain
            catchup_min = catchup_s / 60.0
            catchup_h = catchup_s / 3600.0
            converges = True
        else:
            catchup_s = math.inf
            catchup_min = math.inf
            catchup_h = math.inf
            converges = False
        catchup_rows.append(
            {
                "label": label,
                "backlog_gib": backlog_gib,
                "primary_wal_mibs": p_wal,
                "apply_mibs": app_rate,
                "net_drain_mibs": net_drain,
                "converges": converges,
                "catchup_min": catchup_min if converges else None,
                "catchup_h": catchup_h if converges else None,
            }
        )

    return {
        "db_gib": db_gib,
        "wal_rate_mibs": wal_rate_mibs,
        "wal_rate_gib_h": (wal_rate_mibs * 3600.0) / 1024.0,
        "wal_cap_gib": wal_cap_gib,
        "slot_rows": slot_rows,
        "catchup_rows": catchup_rows,
    }


# ---------------------------------------------------------------------------
# Model 3: AWS EBS gp2 5.4M Burst Credit Depletion, Queue Cliff & EC2 EBS Burst
# ---------------------------------------------------------------------------


def model3_cloud_disk_burst_cliff() -> dict[str, object]:
    """Model 3a: gp2 5.4M credit depletion & idle refill across 100..1,000 GiB volumes.
    Model 3b: Post-exhaustion queue depth & tail latency cliff on 500 GiB gp2.
    Model 3c: EC2 Nitro EBS-optimized 30-min/24h instance bandwidth burst cliff.
    """
    bucket_credits = 5_400_000.0
    burst_cap_iops = 3_000.0
    demand_sustained = 2_400.0

    # Model 3a: gp2 volumes
    vol_sizes = [100.0, 200.0, 500.0, 800.0, 1000.0]
    gp2_rows: list[dict[str, object]] = []
    for sz in vol_sizes:
        base_iops = max(100.0, min(16_000.0, 3.0 * sz))
        burst_iops = max(burst_cap_iops, base_iops)
        # Depletion at 3,000 IOPS peak burst
        if burst_cap_iops > base_iops:
            dep_3000_min = (bucket_credits / (burst_cap_iops - base_iops)) / 60.0
        else:
            dep_3000_min = None
        # Depletion at 2,400 IOPS sustained migration/OLTP
        if demand_sustained > base_iops:
            dep_2400_min = (bucket_credits / (demand_sustained - base_iops)) / 60.0
            drop_ratio_x = demand_sustained / base_iops
        else:
            dep_2400_min = None
            drop_ratio_x = 1.0
        refill_idle_h = (
            (bucket_credits / base_iops) / 3600.0
            if base_iops < burst_cap_iops
            else None
        )
        gp2_rows.append(
            {
                "size_gib": sz,
                "base_iops": base_iops,
                "burst_iops": burst_iops,
                "deplete_at_3000_min": dep_3000_min,
                "deplete_at_2400_min": dep_2400_min,
                "idle_refill_h": refill_idle_h,
                "post_cliff_drop_x": drop_ratio_x,
            }
        )

    # Model 3b: Queue & latency cliff on 500 GiB gp2 (base=1,500 IOPS, burst=3,000 IOPS)
    mu_burst = 3_000.0
    mu_base = 1_500.0
    # (offered_iops, db_worker_cap)
    load_points = [
        (900.0, 64),
        (1_200.0, 64),
        (1_425.0, 64),
        (1_800.0, 128),
        (2_400.0, 256),
    ]
    queue_rows: list[dict[str, object]] = []
    for lam, q_cap in load_points:
        # During burst (M/M/1 exact mean response time W = 1 / (mu - lam))
        rho_burst = lam / mu_burst
        w_burst_ms = 1000.0 / (mu_burst - lam)
        q_burst = rho_burst / (1.0 - rho_burst)

        # After BurstBalance hits 0% (capacity collapses to mu_base = 1,500 IOPS)
        rho_base = lam / mu_base
        if rho_base < 1.0:
            w_base_ms = 1000.0 / (mu_base - lam)
            q_base = rho_base / (1.0 - rho_base)
            saturated = False
        else:
            # Saturated closed-loop DB worker pool: Little's Law W = Q_cap / mu_base
            q_base = float(q_cap)
            w_base_ms = (q_base / mu_base) * 1000.0
            saturated = True

        queue_rows.append(
            {
                "offered_iops": lam,
                "rho_burst": rho_burst,
                "queue_burst": q_burst,
                "latency_burst_ms": w_burst_ms,
                "rho_base": rho_base,
                "queue_base": q_base,
                "latency_base_ms": w_base_ms,
                "latency_jump_x": w_base_ms / w_burst_ms,
                "saturated": saturated,
            }
        )

    # Model 3c: EC2 Nitro EBS-optimized 30-min/24h instance bandwidth burst cliff
    # AWS official specs:
    #   r6i.xlarge  : baseline 1,250 Mbps (156.25 MB/s) / 6,000 IOPS, burst 10,000 Mbps (1,250 MB/s) / 40,000 IOPS
    #   r6i.2xlarge : baseline 2,500 Mbps (312.50 MB/s) / 12,000 IOPS, burst 10,000 Mbps (1,250 MB/s) / 40,000 IOPS
    #   r6i.8xlarge : dedicated 10,000 Mbps (1,250 MB/s) / 40,000 IOPS (no burst bucket)
    demand_mbs = 600.0
    burst_window_min = 30.0
    ec2_specs = [
        ("r6i.xlarge", 156.25, 1250.0, 6_000.0, 40_000.0),
        ("r6i.2xlarge", 312.50, 1250.0, 12_000.0, 40_000.0),
        ("r6i.8xlarge", 1250.0, 1250.0, 40_000.0, 40_000.0),
    ]
    ec2_rows: list[dict[str, object]] = []
    for sku, base_mbs, max_mbs, base_iops, max_iops in ec2_specs:
        if demand_mbs > base_mbs and max_mbs > base_mbs:
            # Bucket holds 30 min of max net burst above baseline: 30 * (max_mbs - base_mbs)
            bucket_mb = burst_window_min * 60.0 * (max_mbs - base_mbs)
            dep_at_600_min = (bucket_mb / (demand_mbs - base_mbs)) / 60.0
            dep_at_max_min = burst_window_min
            clamp_ratio_x = demand_mbs / base_mbs
        else:
            dep_at_600_min = None
            dep_at_max_min = None
            clamp_ratio_x = 1.0
        ec2_rows.append(
            {
                "sku": sku,
                "base_mbs": base_mbs,
                "max_mbs": max_mbs,
                "base_iops": base_iops,
                "max_iops": max_iops,
                "deplete_at_max_min": dep_at_max_min,
                "deplete_at_600_mbs_min": dep_at_600_min,
                "post_clamp_ratio_x": clamp_ratio_x,
            }
        )

    return {
        "bucket_credits": bucket_credits,
        "burst_cap_iops": burst_cap_iops,
        "demand_sustained": demand_sustained,
        "gp2_rows": gp2_rows,
        "queue_rows": queue_rows,
        "ec2_demand_mbs": demand_mbs,
        "ec2_rows": ec2_rows,
    }


# ---------------------------------------------------------------------------
# Model 4: Upgrade x Cloud Disk Resonance Budget & gp2/gp3/io2 Cost Break-Even
# ---------------------------------------------------------------------------


def model4_resonance_and_cost_breakeven() -> dict[str, object]:
    """Model 4a: Superimposed I/O budget during upgrade (unthrottled vs governed).
    Model 4b: AWS US-East-1 list-price monthly cost comparison (gp2 vs gp3 vs io2).
    """
    # Model 4a: Superimposed IOPS and throughput (MiB/s)
    # r6i.2xlarge baseline = 312.50 MB/s = 298.02 MiB/s
    r6i_2xl_base_mibs = (312.50 * 1e6) / (1024.0**2)

    scenarios = [
        {
            "label": "无节流逻辑拷贝 + Checkpoint（500 GiB gp2）",
            "oltp_iops": 2_200.0,
            "copy_iops": 2_600.0,
            "ckpt_iops": 1_400.0,
            "oltp_mibs": 55.0,
            "copy_mibs": 240.0,
            "ckpt_mibs": 95.0,
            "vol_cap_iops": 1_500.0,
            "vol_cap_mibs": 250.0,
            "inst_cap_mibs": r6i_2xl_base_mibs,
        },
        {
            "label": "切流后冷统计信息全表扫 + 刷脏（500 GiB gp2）",
            "oltp_iops": 2_200.0,
            "copy_iops": 3_200.0,  # cold stats seq-scan + ANALYZE
            "ckpt_iops": 1_400.0,
            "oltp_mibs": 55.0,
            "copy_mibs": 180.0,
            "ckpt_mibs": 95.0,
            "vol_cap_iops": 1_500.0,
            "vol_cap_mibs": 250.0,
            "inst_cap_mibs": r6i_2xl_base_mibs,
        },
        {
            "label": "治理态：gp3(6k/350) + 限速拷贝 + 预热 ANALYZE",
            "oltp_iops": 2_200.0,
            "copy_iops": 800.0,
            "ckpt_iops": 600.0,
            "oltp_mibs": 55.0,
            "copy_mibs": 80.0,
            "ckpt_mibs": 50.0,
            "vol_cap_iops": 6_000.0,
            "vol_cap_mibs": 350.0,
            "inst_cap_mibs": r6i_2xl_base_mibs,
        },
    ]
    budget_rows: list[dict[str, object]] = []
    for sc in scenarios:
        tot_iops = sc["oltp_iops"] + sc["copy_iops"] + sc["ckpt_iops"]
        tot_mibs = sc["oltp_mibs"] + sc["copy_mibs"] + sc["ckpt_mibs"]
        eff_mibs_cap = min(sc["vol_cap_mibs"], sc["inst_cap_mibs"])
        iops_ov = tot_iops / sc["vol_cap_iops"]
        bw_ov = tot_mibs / eff_mibs_cap
        iops_headroom_pct = max(0.0, 100.0 * (1.0 - iops_ov))
        bw_headroom_pct = max(0.0, 100.0 * (1.0 - bw_ov))
        budget_rows.append(
            {
                "label": sc["label"],
                "total_iops": tot_iops,
                "total_mibs": tot_mibs,
                "vol_cap_iops": sc["vol_cap_iops"],
                "eff_cap_mibs": eff_mibs_cap,
                "iops_overload_x": iops_ov,
                "bw_overload_x": bw_ov,
                "iops_headroom_pct": iops_headroom_pct,
                "bw_headroom_pct": bw_headroom_pct,
                "healthy": iops_ov <= 0.80 and bw_ov <= 0.80,
            }
        )

    # Model 4b: AWS US-East-1 published list pricing (USD/month)
    # gp2: $0.10/GiB (requires V >= ceil(IOPS/3) GiB for guaranteed baseline IOPS; max 250 MiB/s)
    # gp3: $0.08/GiB + $0.005 * max(0, IOPS - 3000) + $0.04 * max(0, MiB/s - 125)
    # io2: $0.125/GiB + $0.065 * IOPS (first 32,000 IOPS)
    profiles = [
        ("500 GiB / 3,000 IOPS / 250 MiB/s", 500.0, 3_000.0, 250.0),
        ("1,000 GiB / 6,000 IOPS / 400 MiB/s", 1_000.0, 6_000.0, 400.0),
        ("2,000 GiB / 10,000 IOPS / 500 MiB/s", 2_000.0, 10_000.0, 500.0),
        ("4,096 GiB / 16,000 IOPS / 750 MiB/s", 4_096.0, 16_000.0, 750.0),
    ]
    cost_rows: list[dict[str, object]] = []
    for label, req_gib, req_iops, req_mibs in profiles:
        gp2_needed_gib = max(req_gib, float(math.ceil(req_iops / 3.0)))
        gp2_cost = gp2_needed_gib * 0.10
        gp2_bw_ok = req_mibs <= 250.0

        gp3_cost = (
            req_gib * 0.08
            + max(0.0, req_iops - 3_000.0) * 0.005
            + max(0.0, req_mibs - 125.0) * 0.04
        )
        io2_cost = req_gib * 0.125 + req_iops * 0.065
        saving_pct = 100.0 * (1.0 - gp3_cost / gp2_cost)
        cost_rows.append(
            {
                "label": label,
                "req_gib": req_gib,
                "req_iops": req_iops,
                "req_mibs": req_mibs,
                "gp2_needed_gib": gp2_needed_gib,
                "gp2_cost_usd": gp2_cost,
                "gp2_meets_bw": gp2_bw_ok,
                "gp3_cost_usd": gp3_cost,
                "gp3_saving_vs_gp2_pct": saving_pct,
                "io2_cost_usd": io2_cost,
                "io2_to_gp3_ratio": io2_cost / gp3_cost,
            }
        )

    return {
        "r6i_2xl_base_mibs": r6i_2xl_base_mibs,
        "budget_rows": budget_rows,
        "cost_rows": cost_rows,
    }


# ---------------------------------------------------------------------------
# Pretty Printer & Self-Test
# ---------------------------------------------------------------------------


def print_report() -> None:
    m1 = model1_upgrade_downtime_and_rollback()
    m2 = model2_logical_replication_catchup()
    m3 = model3_cloud_disk_burst_cliff()
    m4 = model4_resonance_and_cost_breakeven()

    print(
        "=== MODEL 1: Major DB Upgrade Downtime & Rollback Asymmetry (4 TiB, 80k objects, 6,000 TPS, T+30 min rollback) ==="
    )
    for r in m1["rows"]:
        rev = "YES" if r["in_place_reversible"] else "NO "
        print(
            f"  {r['strategy']:30s} | down={r['planned_downtime_s']:8.1f} s ({r['planned_downtime_min']:6.2f} min) | "
            f"rev={rev} | rollback_RTO={r['rollback_rto_min']:6.2f} min | RPO={r['rollback_rpo_min']:4.1f} min "
            f"(lost={r['lost_tx_at_t30']:10,.0f} tx)"
        )

    print(
        f"\n=== MODEL 2a: Logical Replication Full-Copy WAL Retention (4 TiB, WAL={m2['wal_rate_mibs']:.1f} MiB/s = "
        f"{m2['wal_rate_gib_h']:.1f} GiB/h, cap={m2['wal_cap_gib']:.0f} GiB) ==="
    )
    for r in m2["slot_rows"]:
        print(
            f"  {r['label']:38s} | dur={r['duration_h']:5.2f} h | WAL@25={r['wal_retained_gib']:7.2f} GiB "
            f"({r['cap_ratio']:4.2f}x cap) | WAL@12.5={r['wal_low_retained_gib']:6.2f} GiB | {r['status']}"
        )

    print("\n=== MODEL 2b: Incremental Catch-Up Convergence ===")
    for r in m2["catchup_rows"]:
        if r["converges"]:
            t_str = f"{r['catchup_min']:7.2f} min ({r['catchup_h']:5.2f} h)"
        else:
            t_str = "DIVERGES (inf)        "
        print(
            f"  {r['label']:44s} | backlog={r['backlog_gib']:6.2f} GiB | net={r['net_drain_mibs']:+6.2f} MiB/s | {t_str}"
        )

    print("\n=== MODEL 3a: AWS EBS gp2 5.4M Burst Credit Depletion & Idle Refill ===")
    for r in m3["gp2_rows"]:
        d3000 = (
            f"{r['deplete_at_3000_min']:6.2f} min"
            if r["deplete_at_3000_min"] is not None
            else "SUSTAINED "
        )
        d2400 = (
            f"{r['deplete_at_2400_min']:6.2f} min"
            if r["deplete_at_2400_min"] is not None
            else "SUSTAINED "
        )
        refill_str = (
            f"{r['idle_refill_h']:4.2f} h"
            if r["idle_refill_h"] is not None
            else "N/A   "
        )
        print(
            f"  {r['size_gib']:6.0f} GiB | base={r['base_iops']:5.0f} IOPS | @3000={d3000} | "
            f"@2400={d2400} | refill={refill_str} | post_drop={r['post_cliff_drop_x']:4.2f}x"
        )

    print(
        "\n=== MODEL 3b: 500 GiB gp2 Queue & Latency Cliff (Burst 3,000 IOPS -> Base 1,500 IOPS) ==="
    )
    for r in m3["queue_rows"]:
        tag = "SATURATED" if r["saturated"] else "STABLE   "
        print(
            f"  offered={r['offered_iops']:6.0f} IOPS | burst: q={r['queue_burst']:5.2f}, W={r['latency_burst_ms']:5.2f} ms | "
            f"base: q={r['queue_base']:6.1f}, W={r['latency_base_ms']:6.2f} ms ({r['latency_jump_x']:5.1f}x) | {tag}"
        )

    print(
        f"\n=== MODEL 3c: EC2 Nitro EBS-Optimized 30-min/24h Instance Burst Cliff (demand={m3['ec2_demand_mbs']:.0f} MB/s) ==="
    )
    for r in m3["ec2_rows"]:
        d600 = (
            f"{r['deplete_at_600_mbs_min']:6.2f} min"
            if r["deplete_at_600_mbs_min"] is not None
            else "SUSTAINED "
        )
        print(
            f"  {r['sku']:12s} | base={r['base_mbs']:7.2f} MB/s ({r['base_iops']:6.0f} IOPS) | "
            f"max={r['max_mbs']:7.2f} MB/s | @600MB/s={d600} | clamp={r['post_clamp_ratio_x']:4.2f}x"
        )

    print(
        f"\n=== MODEL 4a: Upgrade x Cloud Disk Resonance Budget (r6i.2xlarge base={m4['r6i_2xl_base_mibs']:.2f} MiB/s) ==="
    )
    for r in m4["budget_rows"]:
        st = "HEALTHY " if r["healthy"] else "OVERLOAD"
        print(
            f"  {r['label']:42s} | IOPS={r['total_iops']:6.0f}/{r['vol_cap_iops']:5.0f} ({r['iops_overload_x']:4.2f}x) | "
            f"BW={r['total_mibs']:5.0f}/{r['eff_cap_mibs']:6.2f} MiB/s ({r['bw_overload_x']:4.2f}x) | {st}"
        )

    print(
        "\n=== MODEL 4b: AWS US-East-1 Monthly Cost Break-Even (gp2 over-provisioned vs gp3 vs io2) ==="
    )
    for r in m4["cost_rows"]:
        bw_flag = "OK  " if r["gp2_meets_bw"] else "FAIL"
        print(
            f"  {r['label']:36s} | gp2({r['gp2_needed_gib']:5.0f} GiB,BW={bw_flag})=${r['gp2_cost_usd']:6.2f} | "
            f"gp3=${r['gp3_cost_usd']:6.2f} (-{r['gp3_saving_vs_gp2_pct']:4.1f}%) | "
            f"io2=${r['io2_cost_usd']:7.2f} ({r['io2_to_gp3_ratio']:4.2f}x gp3)"
        )


def selftest() -> None:
    m1 = model1_upgrade_downtime_and_rollback()
    assert abs(m1["rows"][0]["planned_downtime_min"] - 181.68) < 0.05
    assert abs(m1["rows"][1]["planned_downtime_min"] - 7.33) < 0.05
    assert abs(m1["rows"][1]["rollback_rto_min"] - 174.76) < 0.05
    assert abs(m1["rows"][2]["planned_downtime_min"] - 13.89) < 0.05
    assert abs(m1["rows"][4]["planned_downtime_s"] - 4.5) < 0.01
    assert m1["rows"][4]["rollback_rpo_min"] == 0.0
    assert m1["rows"][4]["lost_tx_at_t30"] == 0.0

    m2 = model2_logical_replication_catchup()
    assert abs(m2["slot_rows"][0]["wal_retained_gib"] - 1280.0) < 0.05
    assert m2["slot_rows"][0]["slot_invalidated"] is True
    assert abs(m2["slot_rows"][1]["wal_retained_gib"] - 640.0) < 0.05
    assert m2["slot_rows"][1]["slot_invalidated"] is True
    assert abs(m2["slot_rows"][2]["wal_retained_gib"] - 320.0) < 0.05
    assert m2["slot_rows"][2]["slot_invalidated"] is False
    assert abs(m2["slot_rows"][3]["wal_retained_gib"] - 21.97) < 0.05
    assert abs(m2["catchup_rows"][0]["catchup_h"] - 18.20) < 0.05
    assert m2["catchup_rows"][1]["converges"] is False
    assert abs(m2["catchup_rows"][2]["catchup_min"] - 78.02) < 0.05
    assert abs(m2["catchup_rows"][3]["catchup_min"] - 5.36) < 0.05
    assert m2["catchup_rows"][4]["converges"] is False

    m3 = model3_cloud_disk_burst_cliff()
    assert abs(m3["gp2_rows"][0]["deplete_at_3000_min"] - 33.33) < 0.05
    assert abs(m3["gp2_rows"][1]["deplete_at_2400_min"] - 50.0) < 0.05
    assert abs(m3["gp2_rows"][2]["deplete_at_3000_min"] - 60.0) < 0.05
    assert abs(m3["gp2_rows"][2]["deplete_at_2400_min"] - 100.0) < 0.05
    assert m3["gp2_rows"][4]["deplete_at_3000_min"] is None
    assert m3["gp2_rows"][4]["idle_refill_h"] is None
    assert abs(m3["queue_rows"][2]["latency_base_ms"] - 13.33) < 0.05
    assert abs(m3["queue_rows"][4]["latency_base_ms"] - 170.67) < 0.05
    assert abs(m3["ec2_rows"][0]["deplete_at_600_mbs_min"] - 73.94) < 0.05
    assert abs(m3["ec2_rows"][1]["deplete_at_600_mbs_min"] - 97.83) < 0.05
    assert m3["ec2_rows"][2]["deplete_at_600_mbs_min"] is None

    m4 = model4_resonance_and_cost_breakeven()
    assert abs(m4["budget_rows"][0]["iops_overload_x"] - 4.13) < 0.05
    assert m4["budget_rows"][2]["healthy"] is True
    assert abs(m4["budget_rows"][2]["iops_headroom_pct"] - 40.0) < 0.05
    assert abs(m4["cost_rows"][0]["gp3_saving_vs_gp2_pct"] - 55.0) < 0.05
    assert abs(m4["cost_rows"][3]["gp3_cost_usd"] - 417.68) < 0.01
    print("calc/26.py selftest: ALL PASS")


if __name__ == "__main__":
    if "--selftest" in sys.argv:
        selftest()
    elif "--json" in sys.argv:
        payload = {
            "chapter": "DATA-26",
            "model1_upgrade_downtime_and_rollback": model1_upgrade_downtime_and_rollback(),
            "model2_logical_replication_catchup": model2_logical_replication_catchup(),
            "model3_cloud_disk_burst_cliff": model3_cloud_disk_burst_cliff(),
            "model4_resonance_and_cost_breakeven": model4_resonance_and_cost_breakeven(),
        }
        print(json.dumps(payload, ensure_ascii=False, indent=2))
    else:
        print_report()
