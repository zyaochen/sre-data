#!/usr/bin/env python3
"""Reproducible arithmetic for DATA-04: Connection Pools, Query Planner Cost & Overload Protection.

Covers four quantitative models cited in book/04-pool-slowquery-overload.md:
  1. Little's Law & Erlang-C M/M/c connection pool queueing curve for 4,000 QPS on
     a 32-connection pool across 3.0 ms..7.9 ms service times (plus 50 ms RPC-in-tx impact).
  2. Microservice direct-connect memory & USL concurrency scaling: 100 Pods x 50 conns
     = 5,000 sessions (work_mem OOM risk & PG 12 ProcArray TPS drop) vs 64-conn pooling.
  3. CBO independence-assumption cardinality collapse: 50M rows with three 1% correlated
     predicates underestimated 10,000x (500,000 -> 50 rows) & Nested Loop random read volume.
  4. Timeout ladder & four-tier overload concurrency budget under a 200 QPS x 5 s slow-SQL burst.

Standard library only. Run directly:
  python3 calc/04.py
  python3 calc/04.py --selftest
  python3 calc/04.py --json
"""

from __future__ import annotations

import json
import math
import sys
from typing import Dict, List


# ---------------------------------------------------------------------------
# Model 1: Little's Law & Erlang-C M/M/c Pool Queueing
# ---------------------------------------------------------------------------


def erlang_c_pool(qps: float, service_ms: float, pool_size: int) -> Dict[str, object]:
    active = qps * (service_ms / 1000.0)
    rho = active / pool_size
    if rho >= 1.0:
        raise ValueError("pool saturated")
    term = 1.0
    sum_terms = 1.0
    for k in range(1, pool_size):
        term *= active / k
        sum_terms += term
    last_term = (term * (active / pool_size)) / (1.0 - rho)
    ec = last_term / (sum_terms + last_term)
    wait_ms = (ec * service_ms) / (pool_size * (1.0 - rho))
    return {
        "qps": qps,
        "service_ms": service_ms,
        "pool_size": pool_size,
        "active": active,
        "util_pct": rho * 100.0,
        "erlang_c_pct": ec * 100.0,
        "wait_ms": wait_ms,
        "total_ms": service_ms + wait_ms,
    }


def model1_pool_queueing() -> Dict[str, object]:
    qps = 4000.0
    pool_size = 32
    rows = [
        erlang_c_pool(qps, ms, pool_size)
        for ms in [3.0, 5.0, 6.5, 7.0, 7.5, 7.8, 7.9]
    ]
    # RPC-in-transaction impact: 5 ms SQL + 50 ms external RPC = 55 ms (11x)
    rpc_service_ms = 5.0 + 50.0
    rpc_active_needed = qps * (rpc_service_ms / 1000.0)
    return {
        "rows": rows,
        "rpc_in_tx": {
            "base_ms": 5.0,
            "rpc_ms": 50.0,
            "total_service_ms": rpc_service_ms,
            "multiplier": rpc_service_ms / 5.0,
            "active_conns_needed": rpc_active_needed,
        },
    }


# ---------------------------------------------------------------------------
# Model 2: Connection Explosion, work_mem OOM & USL Concurrency Peak
# ---------------------------------------------------------------------------


def model2_connection_scaling() -> Dict[str, object]:
    pods = 100
    conns_per_pod = 50
    direct_conns = pods * conns_per_pod
    work_mem_mib = 16.0
    worst_work_mem_gib = (direct_conns * work_mem_mib) / 1024.0

    # Andres Freund PG 12 benchmark: 100 -> 5,000 occasional conns, single active conn TPS
    pg12_tps_100 = 29074.0
    pg12_tps_5000 = 9807.0
    pg12_drop_pct = (1.0 - pg12_tps_5000 / pg12_tps_100) * 100.0

    # USL C(N) = N / (1 + alpha*(N-1) + beta*N*(N-1)), illustrative alpha=0.015, beta=0.0005
    alpha, beta = 0.015, 0.0005
    n_opt = math.floor(math.sqrt((1.0 - alpha) / beta))
    usl_curve = []
    for n in [16, 32, n_opt, 64, 128, 256]:
        c_n = n / (1.0 + alpha * (n - 1) + beta * n * (n - 1))
        usl_curve.append({"concurrency": n, "relative_throughput": c_n})

    return {
        "direct_conns": direct_conns,
        "work_mem_mib": work_mem_mib,
        "worst_work_mem_gib": worst_work_mem_gib,
        "golden_pool_16c": 16 * 2,
        "golden_pool_32c": 32 * 2,
        "pg12_tps_drop_pct": pg12_drop_pct,
        "usl_n_opt": n_opt,
        "usl_curve": usl_curve,
    }


# ---------------------------------------------------------------------------
# Model 3: CBO Independence-Assumption Cardinality Collapse
# ---------------------------------------------------------------------------


def model3_cbo_cardinality() -> Dict[str, object]:
    total_rows = 50_000_000
    sel_a = 0.01
    sel_b = 0.01
    sel_c = 0.01
    actual_rows = int(total_rows * sel_a)  # 500,000 (strongly correlated)
    est_2col = total_rows * sel_a * sel_b  # 5,000
    est_3col = total_rows * sel_a * sel_b * sel_c  # 50
    underest_factor = actual_rows / est_3col

    shared_read_pages = 312_650  # 8 KiB PG pages from EXPLAIN (ANALYZE, BUFFERS)
    random_read_gib = (shared_read_pages * 8.0) / (1024.0 * 1024.0)

    return {
        "total_rows": total_rows,
        "actual_rows": actual_rows,
        "est_2col_independent": int(est_2col),
        "est_3col_independent": int(est_3col),
        "underestimate_factor": underest_factor,
        "shared_read_pages_8k": shared_read_pages,
        "random_read_gib": random_read_gib,
    }


# ---------------------------------------------------------------------------
# Model 4: Timeout Ladder & Slow-Query Overload Concurrency Budget
# ---------------------------------------------------------------------------


def model4_overload_budget() -> Dict[str, object]:
    # Timeout ladder invariant: lock < pool_wait <= stmt < upstream_rpc
    ladder_ms = {
        "lock_timeout": 200,
        "pool_wait_timeout": 250,
        "statement_timeout": 800,
        "upstream_rpc_timeout": 1000,
    }
    orphan_query_ms = 3000
    client_timeout_ms = 1000
    orphan_concurrency_mult = orphan_query_ms / client_timeout_ms

    fast_qps, fast_s = 4000.0, 0.005
    slow_qps, slow_s = 200.0, 5.0
    stmt_timeout_s = 0.8
    pool_size = 64
    quarantine_slots = 4

    fast_conns = fast_qps * fast_s  # 20.0
    slow_conns_naked = slow_qps * slow_s  # 1000.0
    slow_conns_with_timeout = slow_qps * stmt_timeout_s  # 160.0
    fast_remaining_slots = pool_size - quarantine_slots  # 60
    fast_util_after_quarantine_pct = (fast_conns / fast_remaining_slots) * 100.0

    return {
        "timeout_ladder_ms": ladder_ms,
        "ladder_strictly_ordered": (
            ladder_ms["lock_timeout"]
            < ladder_ms["pool_wait_timeout"]
            <= ladder_ms["statement_timeout"]
            < ladder_ms["upstream_rpc_timeout"]
        ),
        "orphan_concurrency_multiplier": orphan_concurrency_mult,
        "fast_active_conns": fast_conns,
        "slow_conns_naked": slow_conns_naked,
        "slow_conns_with_800ms_timeout": slow_conns_with_timeout,
        "pool_size": pool_size,
        "quarantine_slots": quarantine_slots,
        "fast_remaining_slots": fast_remaining_slots,
        "fast_util_after_quarantine_pct": fast_util_after_quarantine_pct,
    }


def compute_all() -> Dict[str, object]:
    return {
        "chapter": "DATA-04",
        "model1_pool_queueing": model1_pool_queueing(),
        "model2_connection_scaling": model2_connection_scaling(),
        "model3_cbo_cardinality": model3_cbo_cardinality(),
        "model4_overload_budget": model4_overload_budget(),
    }


def print_report(data: Dict[str, object]) -> None:
    print("=== MODEL 1: Little's Law & Erlang-C M/M/c Pool Queueing (4000 QPS, c=32) ===")
    for r in data["model1_pool_queueing"]["rows"]:
        print(
            f"  svc={r['service_ms']:3.1f} ms | active={r['active']:4.1f} | util={r['util_pct']:5.1f}% | "
            f"Erlang-C={r['erlang_c_pct']:5.1f}% | wait={r['wait_ms']:5.2f} ms | total={r['total_ms']:5.2f} ms"
        )
    rpc = data["model1_pool_queueing"]["rpc_in_tx"]
    print(
        f"  +50 ms RPC inside tx: {rpc['base_ms']:.0f} -> {rpc['total_service_ms']:.0f} ms "
        f"({rpc['multiplier']:.0f}x), active conns needed = {rpc['active_conns_needed']:.1f}"
    )

    m2 = data["model2_connection_scaling"]
    print("\n=== MODEL 2: Connection Explosion & USL Scaling ===")
    print(
        f"  Direct 100 Pods x 50 = {m2['direct_conns']:,} conns | worst work_mem={m2['worst_work_mem_gib']:.2f} GiB | "
        f"PG12 100->5000 drop={m2['pg12_tps_drop_pct']:.1f}% | USL N_opt={m2['usl_n_opt']}"
    )

    m3 = data["model3_cbo_cardinality"]
    print("\n=== MODEL 3: CBO Independence-Assumption Cardinality Collapse (50M rows) ===")
    print(
        f"  actual={m3['actual_rows']:,} | 2-col est={m3['est_2col_independent']:,} | "
        f"3-col est={m3['est_3col_independent']:,} ({m3['underestimate_factor']:,.0f}x underestimate) | "
        f"312,650 8K reads = {m3['random_read_gib']:.2f} GiB"
    )

    m4 = data["model4_overload_budget"]
    print("\n=== MODEL 4: Timeout Ladder & Slow-Query Concurrency Budget ===")
    print(
        f"  Orphan 3s query under 1s client timeout: {m4['orphan_concurrency_multiplier']:.1f}x concurrency pile-up"
    )
    print(
        f"  Slow 200 QPS x 5s: naked={m4['slow_conns_naked']:.0f} conns | "
        f"800ms stmt_timeout={m4['slow_conns_with_800ms_timeout']:.0f} conns | "
        f"digest quarantine ({m4['quarantine_slots']} slots) leaves {m4['fast_remaining_slots']} slots "
        f"(fast util={m4['fast_util_after_quarantine_pct']:.1f}%)"
    )


def selftest() -> None:
    data = compute_all()

    rows = data["model1_pool_queueing"]["rows"]
    by_ms = {r["service_ms"]: r for r in rows}
    assert abs(by_ms[5.0]["util_pct"] - 62.5) < 0.05
    assert abs(by_ms[5.0]["erlang_c_pct"] - 0.9) < 0.1
    assert abs(by_ms[6.5]["wait_ms"] - 0.20) < 0.01
    assert abs(by_ms[7.0]["wait_ms"] - 0.64) < 0.01
    assert abs(by_ms[7.5]["wait_ms"] - 2.36) < 0.01
    assert abs(by_ms[7.8]["wait_ms"] - 8.18) < 0.01
    assert abs(by_ms[7.9]["erlang_c_pct"] - 91.7) < 0.1
    assert abs(by_ms[7.9]["wait_ms"] - 18.12) < 0.01
    assert abs(by_ms[7.9]["total_ms"] - 26.02) < 0.01
    assert abs(data["model1_pool_queueing"]["rpc_in_tx"]["active_conns_needed"] - 220.0) < 1e-9

    m2 = data["model2_connection_scaling"]
    assert m2["direct_conns"] == 5000
    assert abs(m2["worst_work_mem_gib"] - 78.125) < 1e-6
    assert abs(m2["pg12_tps_drop_pct"] - 66.27) < 0.1

    m3 = data["model3_cbo_cardinality"]
    assert m3["est_3col_independent"] == 50
    assert abs(m3["underestimate_factor"] - 10000.0) < 1e-9
    assert abs(m3["random_read_gib"] - 2.39) < 0.01

    m4 = data["model4_overload_budget"]
    assert m4["ladder_strictly_ordered"] is True
    assert abs(m4["orphan_concurrency_multiplier"] - 3.0) < 1e-9
    assert abs(m4["slow_conns_naked"] - 1000.0) < 1e-9
    assert abs(m4["slow_conns_with_800ms_timeout"] - 160.0) < 1e-9
    assert abs(m4["fast_util_after_quarantine_pct"] - (20.0 / 60.0 * 100.0)) < 1e-6

    print("calc/04.py selftest: ALL PASS")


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
