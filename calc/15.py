#!/usr/bin/env python3
"""Reproducible arithmetic for DATA-15: Cache-DB Consistency (Races, Delayed Double Delete, Lease/CAS & Miss Storm).

Covers three quantitative models cited in book/15-cache-db-consistency.md:
  1. Delete-before-update stale-refill probability (lambda_r=500 QPS, 8 ms write
     window -> 1 - e^-4 = 98.17%) and delayed-double-delete failure under 830 ms
     replica jitter and 8,000 TPS x 10 min lag burst (450 s end lag, 1,800 s peak,
     60.0 min catch-up).
  2. Meta 10 s Lease throttling (17k -> 1.3k QPS, 13.08x) and monotonic-version
     Redis Lua CAS tombstone state machine verification.
  3. Invalidation miss storm against a 20-connection origin pool (8 ms query,
     2,000 QPS safe line @ 80.0% util, Erlang-C 25.6%, total 8.51 ms) vs 5,000 /
     10,000 QPS unjittered spikes and J=5 (1,400 QPS) / J=10 (950 QPS) jittering.

Standard library only. Run directly:
  python3 calc/15.py
  python3 calc/15.py --selftest
  python3 calc/15.py --json
"""

from __future__ import annotations

import json
import math
import sys
from typing import Dict, List


# ---------------------------------------------------------------------------
# Model 1: Delete-Before-Update Race & Delayed Double Delete Failure
# ---------------------------------------------------------------------------


def model1_races_and_delayed_delete() -> Dict[str, object]:
    lambda_r = 500.0
    dt_w_s = 0.008  # 8 ms DB write/fsync window
    race_prob_pct = (1.0 - math.exp(-lambda_r * dt_w_s)) * 100.0

    # Delayed double delete timeline: W commits at 40 ms, sleeps 500 ms -> 2nd DEL at 540 ms;
    # replica jitter 830 ms finishes replay at 850 ms; read at 580 ms refills stale v=1.
    ddd_second_del_ms = 540
    replica_ready_ms = 850
    read_after_del_ms = 580
    ddd_fails = ddd_second_del_ms < read_after_del_ms < replica_ready_ms

    # Burst lag: 8,000 TPS x 10 min, apply=2,000 TPS, post=1,000 TPS
    burst_s = 600.0
    backlog_tx = (8000.0 - 2000.0) * burst_s
    end_lag_s = burst_s * (1.0 - 2000.0 / 8000.0)
    peak_lag_s = burst_s * (8000.0 / 2000.0 - 1.0)
    catchup_min = (backlog_tx / (2000.0 - 1000.0)) / 60.0

    return {
        "delete_before_update_race_pct": race_prob_pct,
        "delayed_double_delete_830ms": {
            "second_del_ms": ddd_second_del_ms,
            "read_ms": read_after_del_ms,
            "replica_ready_ms": replica_ready_ms,
            "stale_refill_occurs": ddd_fails,
        },
        "burst_lag": {
            "backlog_tx": backlog_tx,
            "end_lag_s": end_lag_s,
            "peak_lag_s": peak_lag_s,
            "peak_min": 40.0,
            "catchup_min": catchup_min,
        },
    }


# ---------------------------------------------------------------------------
# Model 2: Meta Lease Throttling & Monotonic-Version Lua CAS Simulation
# ---------------------------------------------------------------------------


def lua_cas_step(
    store: Dict[str, object], new_ver: int, op: str, payload: str
) -> int:
    cur_ver = store.get("ver")
    if cur_ver is not None and new_ver <= cur_ver:
        if op == "DEL" and new_ver == cur_ver:
            store.update({"ver": new_ver, "state": "TOMB", "data": ""})
            return 1
        return 0
    store.update(
        {
            "ver": new_ver,
            "state": "TOMB" if op == "DEL" else "VAL",
            "data": "" if op == "DEL" else payload,
        }
    )
    return 2


def model2_lease_and_version_cas() -> Dict[str, object]:
    lease_before_qps, lease_after_qps = 17000.0, 1300.0
    lease_reduction_x = lease_before_qps / lease_after_qps

    store: Dict[str, object] = {}
    steps = [
        ("SET_v10", lua_cas_step(store, 10, "SET", "price=100"), dict(store)),
        ("DEL_v11_TOMB", lua_cas_step(store, 11, "DEL", ""), dict(store)),
        ("STALE_SET_v10_REJECT", lua_cas_step(store, 10, "SET", "price=100"), dict(store)),
        ("SET_v12", lua_cas_step(store, 12, "SET", "price=200"), dict(store)),
        ("DEL_v12_EQ_TOMB", lua_cas_step(store, 12, "DEL", ""), dict(store)),
    ]
    return {
        "meta_lease_before_qps": lease_before_qps,
        "meta_lease_after_qps": lease_after_qps,
        "meta_lease_reduction_x": lease_reduction_x,
        "lua_cas_trace": [
            {"op": name, "ret": rc, "state": st} for name, rc, st in steps
        ],
    }


# ---------------------------------------------------------------------------
# Model 3: Invalidation Miss Storm vs 20-Connection Origin Pool Ceiling
# ---------------------------------------------------------------------------


def erlang_c_pool(qps: float, service_ms: float, c: int) -> Dict[str, object]:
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
        "qps": qps,
        "active": a,
        "util_pct": rho * 100.0,
        "erlang_c_pct": ec * 100.0,
        "wait_ms": wait_ms,
        "total_ms": service_ms + wait_ms,
    }


def model3_miss_storm_vs_pool() -> Dict[str, object]:
    total_qps = 100_000.0
    h0 = 0.995
    base_db = total_qps * (1.0 - h0)  # 500 QPS
    pool_c, svc_ms = 20, 8.0
    pool_max_qps = pool_c / (svc_ms / 1000.0)  # 2500 QPS
    safe_qps = 2000.0

    scenarios = []
    for label, h1_pct, j in [
        ("Drop 99.5->95.0% (J=1)", 95.0, 1.0),
        ("Drop 99.5->90.0% (J=1)", 90.0, 1.0),
        ("Drop 99.5->95.0% (J=5)", 95.0, 5.0),
        ("Drop 99.5->95.0% (J=10)", 95.0, 10.0),
    ]:
        q_spike = base_db + total_qps * (h0 - h1_pct / 100.0) / j
        scenarios.append(
            {
                "label": label,
                "origin_qps": q_spike,
                "multiplier_x": q_spike / base_db,
                "exceeds_pool_physical_max": q_spike > pool_max_qps,
                "within_safe_2000": q_spike <= safe_qps,
            }
        )

    return {
        "baseline_origin_qps": base_db,
        "pool_physical_max_qps": pool_max_qps,
        "pool_safe_2000": erlang_c_pool(safe_qps, svc_ms, pool_c),
        "scenarios": scenarios,
    }


def compute_all() -> Dict[str, object]:
    return {
        "chapter": "DATA-15",
        "model1_races_and_delayed_delete": model1_races_and_delayed_delete(),
        "model2_lease_and_version_cas": model2_lease_and_version_cas(),
        "model3_miss_storm_vs_pool": model3_miss_storm_vs_pool(),
    }


def print_report(data: Dict[str, object]) -> None:
    m1 = data["model1_races_and_delayed_delete"]
    bl = m1["burst_lag"]
    print("=== MODEL 1: Delete-Before-Update Race & Delayed Double Delete Failure ===")
    print(
        f"  P(race | 500 QPS, 8 ms) = {m1['delete_before_update_race_pct']:.2f}% | "
        f"830 ms jitter defeats 500 ms sleep={m1['delayed_double_delete_830ms']['stale_refill_occurs']}"
    )
    print(
        f"  8k->2k/1k TPS 10 min burst: backlog={bl['backlog_tx']:,.0f} tx, "
        f"end={bl['end_lag_s']:.0f} s, peak={bl['peak_lag_s']:.0f} s, catchup={bl['catchup_min']:.1f} min"
    )

    m2 = data["model2_lease_and_version_cas"]
    print("\n=== MODEL 2: Meta 10 s Lease Throttling & Monotonic Lua CAS ===")
    print(
        f"  Lease peak suppression: {m2['meta_lease_before_qps']:,.0f} -> {m2['meta_lease_after_qps']:,.0f} QPS "
        f"({m2['meta_lease_reduction_x']:.2f}x)"
    )
    for t in m2["lua_cas_trace"]:
        print(f"  {t['op']:22s} -> ret={t['ret']} | store={t['state']}")

    m3 = data["model3_miss_storm_vs_pool"]
    p = m3["pool_safe_2000"]
    print(
        f"\n=== MODEL 3: Miss Storm vs 20-Conn Origin Pool (max={m3['pool_physical_max_qps']:.0f} QPS, "
        f"safe 2k: util={p['util_pct']:.1f}%, EC={p['erlang_c_pct']:.1f}%, total={p['total_ms']:.2f} ms) ==="
    )
    for s in m3["scenarios"]:
        print(
            f"  {s['label']:24s} -> {s['origin_qps']:6.0f} QPS ({s['multiplier_x']:5.2f}x) | "
            f"safe<=2k={s['within_safe_2000']} | >max2.5k={s['exceeds_pool_physical_max']}"
        )


def selftest() -> None:
    data = compute_all()

    m1 = data["model1_races_and_delayed_delete"]
    assert abs(m1["delete_before_update_race_pct"] - 98.17) < 0.01
    assert m1["delayed_double_delete_830ms"]["stale_refill_occurs"] is True
    assert m1["burst_lag"]["end_lag_s"] == 450.0 and m1["burst_lag"]["peak_lag_s"] == 1800.0
    assert abs(m1["burst_lag"]["catchup_min"] - 60.0) < 1e-6

    m2 = data["model2_lease_and_version_cas"]
    assert abs(m2["meta_lease_reduction_x"] - (17000.0 / 1300.0)) < 1e-6
    trace = {t["op"]: t for t in m2["lua_cas_trace"]}
    assert trace["STALE_SET_v10_REJECT"]["ret"] == 0
    assert trace["STALE_SET_v10_REJECT"]["state"]["state"] == "TOMB"
    assert trace["SET_v12"]["ret"] == 2 and trace["SET_v12"]["state"]["data"] == "price=200"
    assert trace["DEL_v12_EQ_TOMB"]["ret"] == 1 and trace["DEL_v12_EQ_TOMB"]["state"]["state"] == "TOMB"

    m3 = data["model3_miss_storm_vs_pool"]
    p = m3["pool_safe_2000"]
    assert abs(p["util_pct"] - 80.0) < 1e-6
    assert abs(p["erlang_c_pct"] - 25.6) < 0.1
    assert abs(p["wait_ms"] - 0.51) < 0.01
    assert abs(p["total_ms"] - 8.51) < 0.01
    by_lbl = {s["label"]: s for s in m3["scenarios"]}
    assert abs(by_lbl["Drop 99.5->95.0% (J=1)"]["origin_qps"] - 5000.0) < 1e-6
    assert abs(by_lbl["Drop 99.5->90.0% (J=1)"]["origin_qps"] - 10000.0) < 1e-6
    assert abs(by_lbl["Drop 99.5->95.0% (J=5)"]["origin_qps"] - 1400.0) < 1e-6
    assert abs(by_lbl["Drop 99.5->95.0% (J=10)"]["origin_qps"] - 950.0) < 1e-6

    print("calc/15.py selftest: ALL PASS")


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
