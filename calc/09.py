#!/usr/bin/env python3
"""Reproducible arithmetic for DATA-09: Cross-Service Consistency (2PC, Outbox, Saga, TCC & Reconciliation).

Covers three quantitative models cited in book/09-2pc-saga-outbox.md:
  1. XA / 2PC single hot-row throughput ceiling (2 ms local fsync -> 500 TPS vs
     40 ms 2PC lock -> 25 TPS, 45 ms -> 22.2 TPS) and 1,800 s coordinator outage
     MVCC dead-tuple bloat (9,000,000 rows, 2.15 GiB).
  2. Erlang-C connection pool queueing for 2,000 QPS on 100 connections across
     4.0..49.5 ms transaction durations (4.00 ms -> 93.20 ms, 23.3x blow-up).
  3. TCC out-of-order anti-suspension timeline (500 ms timeout vs 680 ms late Try)
     and 100M-transaction Bloom Filter reconciliation pre-screen (114.3 MiB @ 1% FP).

Standard library only. Run directly:
  python3 calc/09.py
  python3 calc/09.py --selftest
  python3 calc/09.py --json
"""

from __future__ import annotations

import json
import math
import sys
from typing import Dict, List


# ---------------------------------------------------------------------------
# Model 1: 2PC Single Hot-Row Ceiling & In-Doubt Bloat
# ---------------------------------------------------------------------------


def model1_2pc_ceiling_and_bloat() -> Dict[str, object]:
    local_ms, lock_2pc_ms, full_2pc_ms = 2.0, 40.0, 45.0
    tx_bytes = 512.0
    local_tps = 1000.0 / local_ms
    tps_40ms = 1000.0 / lock_2pc_ms
    tps_45ms = 1000.0 / full_2pc_ms

    # Coordinator crash 1,800 s at 5,000 TPS, 256 B/tuple, 50 GiB live
    outage_s = 1800
    bg_tps = 5000
    dead_tuples = bg_tps * outage_s
    bloat_gib = (dead_tuples * 256.0) / (1024.0**3)
    size_ratio = (50.0 + bloat_gib) / 50.0

    return {
        "local_2ms_tps": local_tps,
        "local_wal_mib_s": (local_tps * tx_bytes) / (1024.0**2),
        "xa_40ms_tps": tps_40ms,
        "xa_40ms_wal_mib_s": (tps_40ms * tx_bytes) / (1024.0**2),
        "xa_45ms_tps": tps_45ms,
        "throughput_drop_x": local_tps / tps_40ms,
        "in_doubt_1800s": {
            "outage_s": outage_s,
            "dead_tuples": dead_tuples,
            "bloat_gib": bloat_gib,
            "size_ratio": size_ratio,
        },
    }


# ---------------------------------------------------------------------------
# Model 2: Erlang-C Pool Queueing Under Cross-Network Lock Hold (2000 QPS, c=100)
# ---------------------------------------------------------------------------


def erlang_c(qps: float, service_ms: float, c: int) -> Dict[str, object]:
    a = qps * (service_ms / 1000.0)
    rho = a / c
    term = 1.0
    s = 1.0
    for k in range(1, c):
        term *= a / k
        s += term
    last = (term * (a / c)) / (1.0 - rho)
    ec = last / (s + last)
    wait_ms = (ec * service_ms) / (c * (1.0 - rho))
    return {
        "service_ms": service_ms,
        "active": a,
        "util_pct": rho * 100.0,
        "erlang_c_pct": ec * 100.0,
        "wait_ms": wait_ms,
        "total_ms": service_ms + wait_ms,
    }


def model2_pool_queueing() -> Dict[str, object]:
    qps, c = 2000.0, 100
    rows = [erlang_c(qps, ms, c) for ms in [4.0, 15.0, 30.0, 40.0, 45.0, 48.0, 49.5]]
    latency_blowup_x = rows[-1]["total_ms"] / rows[0]["total_ms"]
    return {
        "qps": qps,
        "pool_size": c,
        "saturation_service_ms": (c / qps) * 1000.0,
        "latency_blowup_4_to_49_5_x": latency_blowup_x,
        "rows": rows,
    }


# ---------------------------------------------------------------------------
# Model 3: TCC Anti-Suspension & 100M-Tx Reconciliation Bloom Filter
# ---------------------------------------------------------------------------


def model3_tcc_and_reconcile() -> Dict[str, object]:
    # TCC fence timeline: Try timeout at 500 ms, Cancel inserts status=4 at 520-550 ms,
    # late Try arrives at 680 ms and collides on PK (xid, branch_id) -> rejected.
    tcc = {
        "try_timeout_ms": 500,
        "cancel_arrives_ms": 520,
        "tombstone_committed_ms": 550,
        "late_try_arrives_ms": 680,
        "late_try_blocked": 680 > 550,
    }

    # Bloom pre-screen for 100M daily transactions at 1% FP
    n_keys = 100_000_000
    target_fp = 0.01
    ln2 = math.log(2.0)
    bpk = -math.log(target_fp) / (ln2 * ln2)
    hash_k = round(bpk * ln2)
    mem_mib = (n_keys * bpk) / (8.0 * 1024.0 * 1024.0)
    actual_fp_pct = ((1.0 - math.exp(-hash_k / bpk)) ** hash_k) * 100.0

    return {
        "tcc_timeline": tcc,
        "reconcile_bloom": {
            "num_keys": n_keys,
            "target_fp": target_fp,
            "bits_per_key": bpk,
            "hash_k": hash_k,
            "mem_mib": mem_mib,
            "actual_fp_pct": actual_fp_pct,
            "grace_window_s": 120,
        },
    }


def compute_all() -> Dict[str, object]:
    return {
        "chapter": "DATA-09",
        "model1_2pc_ceiling_and_bloat": model1_2pc_ceiling_and_bloat(),
        "model2_pool_queueing": model2_pool_queueing(),
        "model3_tcc_and_reconcile": model3_tcc_and_reconcile(),
    }


def print_report(data: Dict[str, object]) -> None:
    m1 = data["model1_2pc_ceiling_and_bloat"]
    b = m1["in_doubt_1800s"]
    print("=== MODEL 1: 2PC Single Hot-Row Ceiling & Coordinator Outage Bloat ===")
    print(
        f"  Local 2 ms={m1['local_2ms_tps']:.1f} TPS | 2PC 40 ms={m1['xa_40ms_tps']:.1f} TPS "
        f"({m1['throughput_drop_x']:.0f}x drop) | 45 ms={m1['xa_45ms_tps']:.1f} TPS"
    )
    print(
        f"  In-Doubt 1800 s @ 5k TPS: {b['dead_tuples']:,} dead tuples, "
        f"+{b['bloat_gib']:.2f} GiB ({b['size_ratio']:.2f}x live)"
    )

    m2 = data["model2_pool_queueing"]
    print(
        f"\n=== MODEL 2: Erlang-C Pool Queueing (2000 QPS, c=100, saturation={m2['saturation_service_ms']:.0f} ms) ==="
    )
    for r in m2["rows"]:
        print(
            f"  svc={r['service_ms']:4.1f} ms | active={r['active']:4.1f} | util={r['util_pct']:5.1f}% | "
            f"EC={r['erlang_c_pct']:5.1f}% | wait={r['wait_ms']:5.2f} ms | total={r['total_ms']:5.2f} ms"
        )
    print(f"  4.0 ms -> 49.5 ms total latency blow-up = {m2['latency_blowup_4_to_49_5_x']:.1f}x")

    m3 = data["model3_tcc_and_reconcile"]
    rb = m3["reconcile_bloom"]
    print("\n=== MODEL 3: TCC Anti-Suspension & 100M-Tx Reconciliation Bloom Filter ===")
    print(
        f"  TCC late Try @ {m3['tcc_timeline']['late_try_arrives_ms']} ms blocked by tombstone @ "
        f"{m3['tcc_timeline']['tombstone_committed_ms']} ms: {m3['tcc_timeline']['late_try_blocked']}"
    )
    print(
        f"  Bloom 100M keys @ 1% FP: {rb['bits_per_key']:.2f} b/k, k={rb['hash_k']}, "
        f"{rb['mem_mib']:.1f} MiB, actual_fp={rb['actual_fp_pct']:.3f}%, grace={rb['grace_window_s']} s"
    )


def selftest() -> None:
    data = compute_all()

    m1 = data["model1_2pc_ceiling_and_bloat"]
    assert abs(m1["local_2ms_tps"] - 500.0) < 1e-9
    assert abs(m1["xa_40ms_tps"] - 25.0) < 1e-9
    assert abs(m1["xa_45ms_tps"] - (1000.0 / 45.0)) < 1e-6
    assert abs(m1["throughput_drop_x"] - 20.0) < 1e-9
    assert m1["in_doubt_1800s"]["dead_tuples"] == 9_000_000
    assert abs(m1["in_doubt_1800s"]["bloat_gib"] - 2.15) < 0.01

    m2 = data["model2_pool_queueing"]
    by_ms = {r["service_ms"]: r for r in m2["rows"]}
    assert abs(by_ms[4.0]["util_pct"] - 8.0) < 1e-9
    assert abs(by_ms[45.0]["erlang_c_pct"] - 21.7) < 0.1
    assert abs(by_ms[48.0]["wait_ms"] - 7.05) < 0.01
    assert abs(by_ms[49.5]["erlang_c_pct"] - 88.3) < 0.1
    assert abs(by_ms[49.5]["wait_ms"] - 43.70) < 0.01
    assert abs(by_ms[49.5]["total_ms"] - 93.20) < 0.01
    assert abs(m2["latency_blowup_4_to_49_5_x"] - 23.3) < 0.05

    m3 = data["model3_tcc_and_reconcile"]
    assert m3["tcc_timeline"]["late_try_blocked"] is True
    assert abs(m3["reconcile_bloom"]["mem_mib"] - 114.3) < 0.1
    assert abs(m3["reconcile_bloom"]["actual_fp_pct"] - 1.004) < 0.005

    print("calc/09.py selftest: ALL PASS")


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
