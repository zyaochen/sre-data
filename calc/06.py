#!/usr/bin/env python3
"""Reproducible arithmetic for DATA-06: Majority Consensus Quorum, Raft Elections & Linearizable Reads.

Covers three quantitative models cited in book/06-raft-paxos-quorum.md:
  1. Strict Quorum binomial availability, overlap (R+W-N), and fault tolerance across
     (3,2,2), (4,3,3), (5,3,3), (5,4,2), and (5,2,2) at 99.9% node availability.
  2. Multi-region placement survival & commit latency order statistic d_(W):
     dual-DC 2-1 outage failure vs 3-region 2-2-1 (2 ms / 35 ms / 70 ms) survival.
  3. Raft safety invariants: Figure 8 UpToDate vote rule with/without Term-4 no-op,
     single-step (3->4) vs bulk (3->5) membership quorum overlap, and Apply lag check.

Standard library only. Run directly:
  python3 calc/06.py
  python3 calc/06.py --selftest
  python3 calc/06.py --json
"""

from __future__ import annotations

import json
import math
import sys
from typing import Dict, List


# ---------------------------------------------------------------------------
# Model 1: Strict Quorum Availability & Overlap Matrix
# ---------------------------------------------------------------------------


def quorum_metrics(n: int, w: int, r: int, avail_pct: float = 99.9) -> Dict[str, object]:
    p = avail_pct / 100.0
    q = 1.0 - p
    w_unavail = sum(math.comb(n, k) * (p**k) * (q ** (n - k)) for k in range(w))
    r_unavail = sum(math.comb(n, k) * (p**k) * (q ** (n - k)) for k in range(r))
    return {
        "n": n,
        "w": w,
        "r": r,
        "strict": (r + w) > n,
        "overlap": max(0, r + w - n),
        "write_fault_tol": n - w,
        "read_fault_tol": n - r,
        "write_avail_pct": (1.0 - w_unavail) * 100.0,
        "read_avail_pct": (1.0 - r_unavail) * 100.0,
    }


def model1_quorum_matrix() -> Dict[str, object]:
    configs = [(3, 2, 2), (4, 3, 3), (5, 3, 3), (5, 4, 2), (5, 2, 2)]
    rows = [quorum_metrics(n, w, r, 99.9) for n, w, r in configs]
    hw_overhead_4_vs_3_pct = ((4 - 3) / 3.0) * 100.0
    return {
        "node_avail_pct": 99.9,
        "hw_overhead_4_vs_3_pct": hw_overhead_4_vs_3_pct,
        "rows": rows,
    }


# ---------------------------------------------------------------------------
# Model 2: Multi-Region Placement & Commit Latency Order Statistic
# ---------------------------------------------------------------------------


def model2_multiregion_placement() -> Dict[str, object]:
    # Dual-DC 2-1: AZ1=2, AZ2=1, quorum=2
    dual_dc = {"az1": 2, "az2": 1, "quorum": 2}
    dual_dc_survives_az1_outage = dual_dc["az2"] >= dual_dc["quorum"]

    # 3-Region 2-2-1: US-West (2ms) x2, US-Central (35ms) x2, US-East (70ms) x1, W=3
    replica_rtts_ms = sorted([2.0, 2.0, 35.0, 35.0, 70.0])
    quorum_5 = 3
    commit_rtt_ms = replica_rtts_ms[quorum_5 - 1]  # 3rd fastest = 35.0 ms
    regions = {"us_west": 2, "us_central": 2, "us_east": 1}
    total_5 = sum(regions.values())
    survives_any_single_region = all(
        (total_5 - cnt) >= quorum_5 for cnt in regions.values()
    )

    return {
        "dual_dc_2_1": {
            **dual_dc,
            "survives_primary_dc_outage": dual_dc_survives_az1_outage,
        },
        "three_region_2_2_1": {
            "regions": regions,
            "quorum": quorum_5,
            "sorted_rtts_ms": replica_rtts_ms,
            "commit_latency_dW_ms": commit_rtt_ms,
            "survives_any_single_region": survives_any_single_region,
        },
    }


# ---------------------------------------------------------------------------
# Model 3: Raft Safety Invariants (Figure 8, Membership Change, Apply Lag)
# ---------------------------------------------------------------------------


def log_up_to_date(cand_term: int, cand_idx: int, voter_term: int, voter_idx: int) -> bool:
    return (cand_term > voter_term) or (
        cand_term == voter_term and cand_idx >= voter_idx
    )


def model3_raft_invariants() -> Dict[str, object]:
    # Figure 8: S5 has (idx=2, term=3); S3 has (idx=2, term=2) before no-op, (idx=3, term=4) after no-op
    s5_wins_without_noop = log_up_to_date(3, 2, 2, 2)
    s5_wins_after_term4_noop = log_up_to_date(3, 2, 4, 3)

    # Membership change: single-step 3->4 guarantees overlap (2+3=5 > 4);
    # direct 3->5 allows disjoint {S1,S2} (2/3) and {S3,S4,S5} (3/5).
    q3, q4, q5 = 3 // 2 + 1, 4 // 2 + 1, 5 // 2 + 1
    single_step_3_to_4_overlap = q3 + q4 - 4
    bulk_3_to_5_disjoint_possible = (q3 + q5) <= 5

    # etcd endpoint status apply lag example from §3.2
    raft_index = 18_459_210
    raft_applied_node2 = 18_452_800
    apply_lag = raft_index - raft_applied_node2
    apply_lag_threshold = 5000

    return {
        "figure8": {
            "s5_wins_without_noop": s5_wins_without_noop,
            "s5_wins_after_term4_noop": s5_wins_after_term4_noop,
        },
        "membership_change": {
            "q3": q3,
            "q4": q4,
            "q5": q5,
            "single_step_3_to_4_min_overlap": single_step_3_to_4_overlap,
            "bulk_3_to_5_disjoint_possible": bulk_3_to_5_disjoint_possible,
        },
        "apply_lag_example": {
            "raft_index": raft_index,
            "raft_applied_index": raft_applied_node2,
            "lag": apply_lag,
            "threshold": apply_lag_threshold,
            "exceeds_threshold": apply_lag > apply_lag_threshold,
        },
    }


def compute_all() -> Dict[str, object]:
    return {
        "chapter": "DATA-06",
        "model1_quorum_matrix": model1_quorum_matrix(),
        "model2_multiregion_placement": model2_multiregion_placement(),
        "model3_raft_invariants": model3_raft_invariants(),
    }


def print_report(data: Dict[str, object]) -> None:
    print("=== MODEL 1: Strict Quorum Availability & Overlap (p=99.9%) ===")
    for r in data["model1_quorum_matrix"]["rows"]:
        tag = f"strict(ov={r['overlap']})" if r["strict"] else "eventual(ov=0)"
        print(
            f"  ({r['n']},{r['w']},{r['r']}) | {tag:14s} | tol W={r['write_fault_tol']}/R={r['read_fault_tol']} | "
            f"W_avail={r['write_avail_pct']:.6f}% | R_avail={r['read_avail_pct']:.6f}%"
        )

    m2 = data["model2_multiregion_placement"]
    print("\n=== MODEL 2: Multi-Region Placement & Commit Latency d_(W) ===")
    print(
        f"  Dual-DC 2-1: survives primary DC outage = {m2['dual_dc_2_1']['survives_primary_dc_outage']}"
    )
    tr = m2["three_region_2_2_1"]
    print(
        f"  3-Region 2-2-1 (RTTs={tr['sorted_rtts_ms']} ms): commit d_(3)={tr['commit_latency_dW_ms']:.1f} ms | "
        f"survives any single-region outage = {tr['survives_any_single_region']}"
    )

    m3 = data["model3_raft_invariants"]
    print("\n=== MODEL 3: Raft Safety Invariants ===")
    print(
        f"  Figure 8 S5(t=3,i=2) wins vote: before no-op={m3['figure8']['s5_wins_without_noop']} | "
        f"after Term-4 no-op={m3['figure8']['s5_wins_after_term4_noop']}"
    )
    mc = m3["membership_change"]
    print(
        f"  ConfChange: 3->4 min overlap={mc['single_step_3_to_4_min_overlap']} | "
        f"3->5 bulk disjoint split-brain possible={mc['bulk_3_to_5_disjoint_possible']}"
    )
    al = m3["apply_lag_example"]
    print(
        f"  Apply lag example: {al['raft_index']} - {al['raft_applied_index']} = {al['lag']} "
        f"(threshold={al['threshold']}, exceeds={al['exceeds_threshold']})"
    )


def selftest() -> None:
    data = compute_all()

    rows = {
        (r["n"], r["w"], r["r"]): r for r in data["model1_quorum_matrix"]["rows"]
    }
    assert abs(rows[(3, 2, 2)]["write_avail_pct"] - 99.999700) < 1e-5
    assert abs(rows[(4, 3, 3)]["write_avail_pct"] - 99.999401) < 1e-5
    assert rows[(4, 3, 3)]["write_avail_pct"] < rows[(3, 2, 2)]["write_avail_pct"]
    assert abs(rows[(5, 3, 3)]["write_avail_pct"] - 99.999999) < 1e-5
    assert abs(rows[(5, 4, 2)]["write_avail_pct"] - 99.999002) < 1e-5
    assert rows[(5, 2, 2)]["strict"] is False and rows[(5, 2, 2)]["overlap"] == 0

    m2 = data["model2_multiregion_placement"]
    assert m2["dual_dc_2_1"]["survives_primary_dc_outage"] is False
    assert abs(m2["three_region_2_2_1"]["commit_latency_dW_ms"] - 35.0) < 1e-9
    assert m2["three_region_2_2_1"]["survives_any_single_region"] is True

    m3 = data["model3_raft_invariants"]
    assert m3["figure8"]["s5_wins_without_noop"] is True
    assert m3["figure8"]["s5_wins_after_term4_noop"] is False
    assert m3["membership_change"]["single_step_3_to_4_min_overlap"] == 1
    assert m3["membership_change"]["bulk_3_to_5_disjoint_possible"] is True
    assert m3["apply_lag_example"]["lag"] == 6410
    assert m3["apply_lag_example"]["exceeds_threshold"] is True

    print("calc/06.py selftest: ALL PASS")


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
