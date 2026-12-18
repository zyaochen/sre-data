#!/usr/bin/env python3
"""Reproducible arithmetic for DATA-01: B+Tree & LSM-Tree Physical Anatomy, WAL/fsync & Write Amplification.

Covers four quantitative models cited in book/01-btree-lsm-wal.md:
  1. B+Tree fanout, leaf pages, tree height, internal-node RAM, and disk read IOPS
     for 100M rows on 16 KiB (InnoDB) vs 8 KiB (PostgreSQL) pages.
  2. LSM-Tree Bloom Filter sizing (bits/key, hash functions k, memory MiB, actual FP)
     for 100M keys at 1% false-positive rate.
  3. RUM Conjecture trade-off: Leveled vs Size-Tiered LSM WAF & SAF across L=2..5
     levels (T=10, w_wal=1.0) and steady-state disk write bandwidth amplification.
  4. WAL fsync durability ceiling & MySQL double-1 Group Commit throughput scaling
     across batch sizes 1, 8, 32, 128 on a 2.0 ms fsync cloud volume.

Standard library only. Run directly:
  python3 calc/01.py
  python3 calc/01.py --selftest
  python3 calc/01.py --json
"""

from __future__ import annotations

import json
import math
import sys
from typing import Dict, List


# ---------------------------------------------------------------------------
# Model 1: B+Tree Geometry, Internal RAM & Read IOPS
# ---------------------------------------------------------------------------


def btree_geometry(
    rows: int,
    page_kib: float,
    row_bytes: float = 200.0,
    key_ptr_bytes: float = 24.0,
    fill_factor: float = 0.7,
    qps: float = 10000.0,
    leaf_hit_pct: float = 95.0,
) -> Dict[str, object]:
    eff_bytes = page_kib * 1024.0 * fill_factor
    leaf_cap = max(1, math.floor(eff_bytes / row_bytes))
    fanout = max(2, math.floor(eff_bytes / key_ptr_bytes))
    leaf_pages = max(1, math.ceil(rows / leaf_cap))
    height = 1 if leaf_pages == 1 else 1 + math.ceil(math.log(leaf_pages, fanout))
    internal_pages = sum(math.ceil(leaf_pages / (fanout**k)) for k in range(1, height))
    internal_gib = (internal_pages * page_kib) / (1024.0 * 1024.0)
    leaf_gib = (leaf_pages * page_kib) / (1024.0 * 1024.0)
    disk_iops = qps * (1.0 - leaf_hit_pct / 100.0)
    return {
        "rows": rows,
        "page_kib": page_kib,
        "fill_factor": fill_factor,
        "leaf_cap": leaf_cap,
        "fanout": fanout,
        "leaf_pages": leaf_pages,
        "leaf_gib": leaf_gib,
        "height": height,
        "internal_pages": internal_pages,
        "internal_gib": internal_gib,
        "qps": qps,
        "leaf_hit_pct": leaf_hit_pct,
        "disk_read_iops": disk_iops,
    }


def model1_btree() -> Dict[str, object]:
    innodb_95 = btree_geometry(100_000_000, 16.0, 200.0, 24.0, 0.7, 10000.0, 95.0)
    innodb_20 = btree_geometry(100_000_000, 16.0, 200.0, 24.0, 0.7, 10000.0, 20.0)
    pg_95 = btree_geometry(100_000_000, 8.0, 200.0, 24.0, 0.7, 10000.0, 95.0)
    return {
        "innodb_16k_95pct_hit": innodb_95,
        "innodb_16k_20pct_hit": innodb_20,
        "postgres_8k_95pct_hit": pg_95,
    }


# ---------------------------------------------------------------------------
# Model 2: LSM Bloom Filter Sizing
# ---------------------------------------------------------------------------


def model2_bloom() -> Dict[str, object]:
    ln2 = math.log(2.0)
    rows = []
    for num_keys, target_fp in [
        (100_000_000, 0.01),
        (100_000_000, 0.001),
        (1_000_000_000, 0.01),
    ]:
        bits_per_key = -math.log(target_fp) / (ln2 * ln2)
        hash_k = max(1, round(bits_per_key * ln2))
        mem_mib = (num_keys * bits_per_key) / (8.0 * 1024.0 * 1024.0)
        actual_fp = (1.0 - math.exp(-hash_k / bits_per_key)) ** hash_k
        rows.append(
            {
                "num_keys": num_keys,
                "target_fp": target_fp,
                "bits_per_key": bits_per_key,
                "hash_k": hash_k,
                "mem_mib": mem_mib,
                "actual_fp_pct": actual_fp * 100.0,
            }
        )
    return {"rows": rows}


# ---------------------------------------------------------------------------
# Model 3: RUM Trade-off — Leveled vs Size-Tiered LSM WAF & SAF
# ---------------------------------------------------------------------------


def model3_lsm_waf() -> Dict[str, object]:
    size_ratio = 10.0
    wal_factor = 1.0
    fg_mib_s = 50.0
    rows = []
    for levels in [2, 3, 4, 5]:
        waf_leveled = wal_factor + 1.0 + (levels - 1) * size_ratio
        saf_leveled = 1.0 + 1.0 / (size_ratio - 1.0)
        waf_tiered = wal_factor + float(levels)
        saf_tiered = size_ratio
        leveled_disk_mib_s = fg_mib_s * waf_leveled
        rows.append(
            {
                "levels": levels,
                "size_ratio": size_ratio,
                "wal_factor": wal_factor,
                "waf_leveled": waf_leveled,
                "saf_leveled": saf_leveled,
                "waf_tiered": waf_tiered,
                "saf_tiered": saf_tiered,
                "leveled_disk_mib_s_at_50fg": leveled_disk_mib_s,
                "leveled_disk_gib_s_at_50fg": leveled_disk_mib_s / 1024.0,
            }
        )
    return {"fg_write_mib_s": fg_mib_s, "rows": rows}


# ---------------------------------------------------------------------------
# Model 4: WAL fsync Ceiling & Group Commit Scaling
# ---------------------------------------------------------------------------


def model4_wal_group_commit() -> Dict[str, object]:
    fsync_ms = 2.0
    tx_bytes = 512.0
    serial_tps = 1000.0 / fsync_ms
    rows = []
    for batch in [1, 8, 32, 128]:
        group_tps = serial_tps * batch
        wal_mib_s = (group_tps * tx_bytes) / (1024.0 * 1024.0)
        rows.append(
            {
                "batch_size": batch,
                "serial_tps": serial_tps,
                "group_tps": group_tps,
                "wal_mib_s": wal_mib_s,
            }
        )
    return {"fsync_ms": fsync_ms, "tx_bytes": tx_bytes, "rows": rows}


def compute_all() -> Dict[str, object]:
    return {
        "chapter": "DATA-01",
        "model1_btree": model1_btree(),
        "model2_bloom": model2_bloom(),
        "model3_lsm_waf": model3_lsm_waf(),
        "model4_wal_group_commit": model4_wal_group_commit(),
    }


def print_report(data: Dict[str, object]) -> None:
    print("=== MODEL 1: B+Tree Geometry & Read IOPS (100M rows, 200 B row, 24 B key+ptr, fill=0.7) ===")
    for label, row in data["model1_btree"].items():
        print(
            f"  {label:24s} | page={row['page_kib']:4.0f} KiB | fanout={row['fanout']:3d} | "
            f"leaves={row['leaf_pages']:,} ({row['leaf_gib']:.2f} GiB) | H={row['height']} | "
            f"intRAM={row['internal_gib']:.2f} GiB | read={row['disk_read_iops']:.1f} IOPS"
        )

    print("\n=== MODEL 2: LSM Bloom Filter Sizing ===")
    for r in data["model2_bloom"]["rows"]:
        print(
            f"  keys={r['num_keys']:13,d} | target_fp={r['target_fp']:5.3f} | "
            f"bits/key={r['bits_per_key']:.2f} | k={r['hash_k']} | "
            f"RAM={r['mem_mib']:7.1f} MiB | actual_fp={r['actual_fp_pct']:.3f}%"
        )

    print("\n=== MODEL 3: LSM RUM Trade-off — Leveled vs Tiered (T=10, WAL=1.0, fg=50 MiB/s) ===")
    for r in data["model3_lsm_waf"]["rows"]:
        print(
            f"  L={r['levels']} | Leveled WAF={r['waf_leveled']:4.1f}x SAF={r['saf_leveled']:.2f}x "
            f"(disk={r['leveled_disk_mib_s_at_50fg']:6.0f} MiB/s = {r['leveled_disk_gib_s_at_50fg']:.2f} GiB/s) | "
            f"Tiered WAF={r['waf_tiered']:3.1f}x SAF={r['saf_tiered']:.1f}x"
        )

    print("\n=== MODEL 4: WAL fsync & Group Commit Scaling (fsync=2.0 ms, 512 B/tx) ===")
    for r in data["model4_wal_group_commit"]["rows"]:
        print(
            f"  batch={r['batch_size']:3d} | serial={r['serial_tps']:.1f} TPS | "
            f"group={r['group_tps']:7.1f} TPS | WAL={r['wal_mib_s']:5.2f} MiB/s"
        )


def selftest() -> None:
    data = compute_all()

    m1 = data["model1_btree"]
    ino = m1["innodb_16k_95pct_hit"]
    assert ino["fanout"] == 477
    assert ino["leaf_pages"] == 1_754_386
    assert ino["height"] == 4
    assert abs(ino["internal_gib"] - 0.06) < 0.01
    assert abs(ino["leaf_gib"] - 26.77) < 0.01
    assert abs(ino["disk_read_iops"] - 500.0) < 1e-9
    assert abs(m1["innodb_16k_20pct_hit"]["disk_read_iops"] - 8000.0) < 1e-9

    pg = m1["postgres_8k_95pct_hit"]
    assert pg["fanout"] == 238
    assert pg["leaf_pages"] == 3_571_429
    assert pg["height"] == 4
    assert abs(pg["internal_gib"] - 0.11) < 0.01

    b100m = data["model2_bloom"]["rows"][0]
    assert abs(b100m["bits_per_key"] - 9.59) < 0.01
    assert b100m["hash_k"] == 7
    assert abs(b100m["mem_mib"] - 114.3) < 0.1
    assert abs(b100m["actual_fp_pct"] - 1.004) < 0.005

    w_rows = data["model3_lsm_waf"]["rows"]
    assert [r["waf_leveled"] for r in w_rows] == [12.0, 22.0, 32.0, 42.0]
    assert [r["waf_tiered"] for r in w_rows] == [3.0, 4.0, 5.0, 6.0]
    assert abs(w_rows[2]["saf_leveled"] - 10.0 / 9.0) < 1e-9
    assert abs(w_rows[2]["leveled_disk_mib_s_at_50fg"] - 1600.0) < 1e-9
    assert abs(w_rows[2]["leveled_disk_gib_s_at_50fg"] - 1.5625) < 1e-6

    g_rows = data["model4_wal_group_commit"]["rows"]
    assert [r["group_tps"] for r in g_rows] == [500.0, 4000.0, 16000.0, 64000.0]
    assert abs(g_rows[0]["wal_mib_s"] - 0.244140625) < 1e-6
    assert abs(g_rows[2]["wal_mib_s"] - 7.8125) < 1e-6
    assert abs(g_rows[3]["wal_mib_s"] - 31.25) < 1e-6

    print("calc/01.py selftest: ALL PASS")


def main(argv: List[str]) -> int:
    if "--selftest" in argv:
        selftest()
        return 0
    data = compute_all()
    if "--json" in argv:
        print(json.dumps(data, ensure_ascii=False, indent=2))
        return 0
    print_report(data)
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
