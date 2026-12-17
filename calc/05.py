#!/usr/bin/env python3
"""Reproducible arithmetic for DATA-05: Silent Data Corruption, Backups & PITR Recovery.

Covers three quantitative models cited in book/05-corruption-backup-pitr.md:
  1. Poisson Unrecoverable Read Error (URE) probability across 4..96 TB full-array
     scans at SATA 10^-14 and enterprise nearline/NVMe 10^-15 BER limits.
  2. Three-stage PITR RTO convergence (snapshot restore + WAL replay + live ingest
     catch-up) for a 2,048 GiB database at 16, 32, and 64 MiB/s replay speeds.
  3. Logical dump vs physical restore throughput ceiling and 3,600 s delayed replica
     truncation buffer & cold QD=1 page-fault ceiling.

Standard library only. Run directly:
  python3 calc/05.py
  python3 calc/05.py --selftest
  python3 calc/05.py --json
"""

from __future__ import annotations

import json
import math
import sys
from typing import Dict, List


# ---------------------------------------------------------------------------
# Model 1: Poisson URE / Bit-Rot Scan Probability
# ---------------------------------------------------------------------------


def model1_bitrot_ure() -> Dict[str, object]:
    sizes_tb = [4.0, 12.0, 24.0, 48.0, 96.0]
    rows = []
    for tb in sizes_tb:
        bits = tb * 8.0e12
        entry: Dict[str, object] = {"array_tb": tb, "total_bits": bits}
        for exp in [14, 15]:
            lam = bits * (10.0 ** (-exp))
            prob_pct = (-math.expm1(-lam)) * 100.0
            entry[f"ber_1e-{exp}"] = {
                "expected_ures": lam,
                "prob_at_least_one_pct": prob_pct,
            }
        rows.append(entry)
    return {"rows": rows}


# ---------------------------------------------------------------------------
# Model 2: Three-Stage PITR RTO Convergence
# ---------------------------------------------------------------------------


def pitr_stages(
    snap_gib: float,
    restore_mib_s: float,
    wal_gib: float,
    replay_mib_s: float,
    ingest_mib_s: float,
) -> Dict[str, object]:
    if replay_mib_s <= ingest_mib_s:
        raise ValueError("replay_mib_s must exceed ingest_mib_s")
    restore_s = (snap_gib * 1024.0) / restore_mib_s
    replay_s = (wal_gib * 1024.0) / replay_mib_s
    net_catchup_mib_s = replay_mib_s - ingest_mib_s
    catchup_s = ((restore_s + replay_s) * ingest_mib_s) / net_catchup_mib_s
    total_s = restore_s + replay_s + catchup_s
    return {
        "replay_mib_s": replay_mib_s,
        "ingest_mib_s": ingest_mib_s,
        "net_catchup_mib_s": net_catchup_mib_s,
        "restore_s": restore_s,
        "replay_s": replay_s,
        "catchup_s": catchup_s,
        "total_s": total_s,
        "rto_min": total_s / 60.0,
    }


def model2_pitr_rto() -> Dict[str, object]:
    snap_gib = 2048.0
    restore_mib_s = 512.0
    wal_gib = 128.0
    ingest_mib_s = 8.0
    modes = [
        ("Parallel prefetch (64 MiB/s, 8x ingest)", 64.0),
        ("Moderate replay (32 MiB/s, 4x ingest)", 32.0),
        ("Serial cold read (16 MiB/s, 2x ingest)", 16.0),
    ]
    rows = []
    for label, replay_mib_s in modes:
        r = pitr_stages(snap_gib, restore_mib_s, wal_gib, replay_mib_s, ingest_mib_s)
        r["label"] = label
        rows.append(r)
    return {
        "snap_gib": snap_gib,
        "restore_mib_s": restore_mib_s,
        "wal_gib": wal_gib,
        "ingest_mib_s": ingest_mib_s,
        "rows": rows,
    }


# ---------------------------------------------------------------------------
# Model 3: Logical vs Physical Restore & Delayed Replica Truncation Window
# ---------------------------------------------------------------------------


def model3_restore_and_delay() -> Dict[str, object]:
    db_gib = 2048.0
    db_mib = db_gib * 1024.0
    logical_slow_h = (db_mib / 30.0) / 3600.0
    logical_fast_h = (db_mib / 80.0) / 3600.0
    physical_slow_min = (db_mib / 500.0) / 60.0
    physical_fast_min = (db_mib / 2000.0) / 60.0

    # Cold QD=1 page fault ceiling at 120 us NVMe latency
    qd1_fault_lat_us = 120.0
    qd1_iops_ceiling = 1_000_000.0 / qd1_fault_lat_us

    # Delayed replica (3600 s) with alert fired at t=180 s
    source_delay_s = 3600
    alert_detect_s = 180
    remaining_buffer_s = source_delay_s - alert_detect_s

    return {
        "db_gib": db_gib,
        "logical_restore_hours_range": [logical_fast_h, logical_slow_h],
        "physical_restore_min_range": [physical_fast_min, physical_slow_min],
        "qd1_120us_iops_ceiling": qd1_iops_ceiling,
        "delayed_replica": {
            "source_delay_s": source_delay_s,
            "alert_detect_s": alert_detect_s,
            "remaining_buffer_s": remaining_buffer_s,
        },
    }


def compute_all() -> Dict[str, object]:
    return {
        "chapter": "DATA-05",
        "model1_bitrot_ure": model1_bitrot_ure(),
        "model2_pitr_rto": model2_pitr_rto(),
        "model3_restore_and_delay": model3_restore_and_delay(),
    }


def print_report(data: Dict[str, object]) -> None:
    print("=== MODEL 1: Poisson Full-Array Scan URE Probability ===")
    for r in data["model1_bitrot_ure"]["rows"]:
        b14 = r["ber_1e-14"]
        b15 = r["ber_1e-15"]
        print(
            f"  {r['array_tb']:4.0f} TB | BER 1e-14: E={b14['expected_ures']:.3f}, P(>=1)={b14['prob_at_least_one_pct']:6.2f}% | "
            f"BER 1e-15: E={b15['expected_ures']:.3f}, P(>=1)={b15['prob_at_least_one_pct']:5.2f}%"
        )

    print("\n=== MODEL 2: Three-Stage PITR RTO (2048 GiB snap @512 MiB/s, 128 GiB WAL, 8 MiB/s ingest) ===")
    for r in data["model2_pitr_rto"]["rows"]:
        print(
            f"  {r['label']:40s} | restore={r['restore_s']:4.0f}s + replay={r['replay_s']:4.0f}s + "
            f"catchup={r['catchup_s']:5.0f}s = RTO {r['rto_min']:5.1f} min"
        )

    m3 = data["model3_restore_and_delay"]
    dr = m3["delayed_replica"]
    print("\n=== MODEL 3: Logical vs Physical Throughput & Delayed Replica Window ===")
    print(
        f"  2048 GiB logical (30-80 MiB/s): {m3['logical_restore_hours_range'][0]:.1f}-{m3['logical_restore_hours_range'][1]:.1f} h | "
        f"physical (500-2000 MiB/s): {m3['physical_restore_min_range'][0]:.1f}-{m3['physical_restore_min_range'][1]:.1f} min"
    )
    print(
        f"  Cold QD=1 @120us ceiling={m3['qd1_120us_iops_ceiling']:,.0f} faults/s | "
        f"Delayed replica ({dr['source_delay_s']}s - {dr['alert_detect_s']}s) -> {dr['remaining_buffer_s']}s buffer left"
    )


def selftest() -> None:
    data = compute_all()

    b_by_tb = {r["array_tb"]: r for r in data["model1_bitrot_ure"]["rows"]}
    assert abs(b_by_tb[4.0]["ber_1e-14"]["prob_at_least_one_pct"] - 27.39) < 0.01
    assert abs(b_by_tb[48.0]["ber_1e-14"]["expected_ures"] - 3.840) < 1e-6
    assert abs(b_by_tb[48.0]["ber_1e-14"]["prob_at_least_one_pct"] - 97.85) < 0.01
    assert abs(b_by_tb[96.0]["ber_1e-14"]["prob_at_least_one_pct"] - 99.95) < 0.01
    assert abs(b_by_tb[48.0]["ber_1e-15"]["prob_at_least_one_pct"] - 31.89) < 0.01
    assert abs(b_by_tb[96.0]["ber_1e-15"]["prob_at_least_one_pct"] - 53.61) < 0.01

    p_rows = data["model2_pitr_rto"]["rows"]
    assert abs(p_rows[0]["restore_s"] - 4096.0) < 1e-9
    assert abs(p_rows[0]["replay_s"] - 2048.0) < 1e-9
    assert abs(p_rows[0]["catchup_s"] - 877.714) < 0.01
    assert abs(p_rows[0]["rto_min"] - 117.0) < 0.1
    assert abs(p_rows[1]["rto_min"] - 182.0) < 0.1
    assert abs(p_rows[2]["replay_s"] - 8192.0) < 1e-9
    assert abs(p_rows[2]["catchup_s"] - 12288.0) < 1e-9
    assert abs(p_rows[2]["rto_min"] - 409.6) < 0.05

    m3 = data["model3_restore_and_delay"]
    assert m3["delayed_replica"]["remaining_buffer_s"] == 3420
    assert abs(m3["qd1_120us_iops_ceiling"] - 8333.33) < 1.0

    print("calc/05.py selftest: ALL PASS")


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
