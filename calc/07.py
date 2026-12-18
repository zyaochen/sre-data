#!/usr/bin/env python3
"""Reproducible arithmetic for DATA-07: Physical Clocks, Leases, Fencing Tokens & TrueTime/HLC.

Covers three quantitative models cited in book/07-clock-lease-fencing.md:
  1. Quartz oscillator drift accumulation (20 ppm & 500 ppm/day), NTP vs chrony
     1 s leap-second slew time, asymmetric path error, and chronyc error bound.
  2. Raft Leader Lease safe window W_safe = L*(1-rho)/(1+rho) - RTT - T_gc across
     all six production & split-brain scenarios (against the 200 ms safety floor).
  3. Spanner TrueTime 2*epsilon Commit-Wait (epsilon=7 ms -> 14 ms wait), HLC
     80% max_offset crash-exit guard (500 ms -> 400 ms), and Fencing Token CAS.

Standard library only. Run directly:
  python3 calc/07.py
  python3 calc/07.py --selftest
  python3 calc/07.py --json
"""

from __future__ import annotations

import json
import sys
from typing import Dict, List


# ---------------------------------------------------------------------------
# Model 1: Quartz Drift, Slew Convergence & Chrony Error Bound
# ---------------------------------------------------------------------------


def model1_clock_drift() -> Dict[str, object]:
    sec_per_day = 86400.0
    drift_20ppm_s_day = 20e-6 * sec_per_day  # 1.728 s
    drift_500ppm_ms_s = 500e-6 * 1000.0  # 0.5 ms/s
    drift_500ppm_s_day = 500e-6 * sec_per_day  # 43.2 s

    # Slew time to absorb a 1.0 s leap second
    ntpd_slew_1s = 1.0 / 500e-6  # 2000 s
    chrony_slew_1s = 1.0 / (83333e-6)  # ~12.0 s

    # chronyc tracking example: Root dispersion + 0.5 * Root delay
    root_delay_ms = 0.412
    root_dispersion_ms = 0.3185
    chrony_error_bound_ms = root_dispersion_ms + 0.5 * root_delay_ms  # 0.5245 ms

    # One-way queuing asymmetry (8 ms forward delay -> 4 ms offset bias)
    asymmetric_queue_ms = 8.0
    ntp_offset_bias_ms = 0.5 * asymmetric_queue_ms

    return {
        "drift_20ppm_s_per_day": drift_20ppm_s_day,
        "drift_500ppm_ms_per_s": drift_500ppm_ms_s,
        "drift_500ppm_s_per_day": drift_500ppm_s_day,
        "ntpd_1s_slew_sec": ntpd_slew_1s,
        "chrony_1s_slew_sec": chrony_slew_1s,
        "chrony_error_bound_ms": chrony_error_bound_ms,
        "ntp_asymmetric_8ms_bias_ms": ntp_offset_bias_ms,
    }


# ---------------------------------------------------------------------------
# Model 2: Raft Leader Lease Safe Window
# ---------------------------------------------------------------------------


def raft_lease_calc(
    label: str, lease_ms: float, ppm: float, rtt_ms: float, gc_ms: float
) -> Dict[str, object]:
    rho = ppm * 1e-6
    eff_ms = lease_ms * (1.0 - rho) / (1.0 + rho)
    drift_guard_ms = lease_ms - eff_ms
    safe_window_ms = eff_ms - rtt_ms - gc_ms
    return {
        "label": label,
        "lease_ms": lease_ms,
        "ppm": ppm,
        "rtt_ms": rtt_ms,
        "gc_ms": gc_ms,
        "drift_guard_ms": drift_guard_ms,
        "safe_window_ms": safe_window_ms,
        "is_safe": safe_window_ms > 0.0,
        "above_200ms_floor": safe_window_ms >= 200.0,
    }


def model2_raft_lease() -> Dict[str, object]:
    cases = [
        ("Same-AZ steady", 1000.0, 200.0, 2.0, 50.0),
        ("Standard prod", 1000.0, 500.0, 10.0, 200.0),
        ("Cross-region + mid GC", 1000.0, 500.0, 50.0, 500.0),
        ("Heavy GC near floor", 1000.0, 500.0, 10.0, 750.0),
        ("Short lease high risk", 500.0, 500.0, 50.0, 400.0),
        ("Pause breach split-brain", 500.0, 500.0, 50.0, 500.0),
    ]
    return {"min_prod_floor_ms": 200.0, "rows": [raft_lease_calc(*c) for c in cases]}


# ---------------------------------------------------------------------------
# Model 3: TrueTime 2*epsilon Commit-Wait, HLC Guard & Fencing Token
# ---------------------------------------------------------------------------


def model3_truetime_hlc_fencing() -> Dict[str, object]:
    # Spanner TrueTime commit-wait at epsilon=7 ms
    eps_ms = 7.0
    t1_start_ms = 7.0
    t1_tt_interval = [t1_start_ms - eps_ms, t1_start_ms + eps_ms]  # [0, 14]
    s1_ms = t1_tt_interval[1]  # 14.0 ms
    commit_wait_ms = 2.0 * eps_ms  # 14.0 ms
    t1_unlock_ms = t1_start_ms + commit_wait_ms  # 21.0 ms
    # Any T2 starting after t1_unlock_ms has latest >= t_start > 21 > s1=14
    t2_min_latest_ms = t1_unlock_ms  # even if local clock lags by full epsilon

    # CockroachDB HLC crash-exit threshold (80% of max_offset)
    hlc_max_offset_ms = 500.0
    hlc_exit_threshold_ms = 0.80 * hlc_max_offset_ms  # 400.0 ms

    # Fencing Token CAS check: Client 1 (#33) wakes after 12 s GC > 10 s TTL; Client 2 wrote #34
    max_seen_token = 34
    zombie_token = 33
    zombie_accepted = zombie_token > max_seen_token

    return {
        "truetime": {
            "epsilon_ms": eps_ms,
            "t1_start_ms": t1_start_ms,
            "t1_tt_interval_ms": t1_tt_interval,
            "s1_ms": s1_ms,
            "commit_wait_ms": commit_wait_ms,
            "t1_unlock_ms": t1_unlock_ms,
            "t2_min_latest_ms": t2_min_latest_ms,
            "external_consistency_holds": t2_min_latest_ms > s1_ms,
        },
        "hlc": {
            "max_offset_ms": hlc_max_offset_ms,
            "crash_exit_threshold_ms": hlc_exit_threshold_ms,
        },
        "fencing_token": {
            "lock_ttl_s": 10,
            "gc_pause_s": 12,
            "max_seen_token": max_seen_token,
            "zombie_token": zombie_token,
            "zombie_write_accepted": zombie_accepted,
        },
    }


def compute_all() -> Dict[str, object]:
    return {
        "chapter": "DATA-07",
        "model1_clock_drift": model1_clock_drift(),
        "model2_raft_lease": model2_raft_lease(),
        "model3_truetime_hlc_fencing": model3_truetime_hlc_fencing(),
    }


def print_report(data: Dict[str, object]) -> None:
    m1 = data["model1_clock_drift"]
    print("=== MODEL 1: Quartz Crystal Drift, Slew & Chrony Bound ===")
    print(
        f"  20 ppm = {m1['drift_20ppm_s_per_day']:.2f} s/day | 500 ppm = {m1['drift_500ppm_ms_per_s']:.1f} ms/s = "
        f"{m1['drift_500ppm_s_per_day']:.1f} s/day"
    )
    print(
        f"  1 s leap slew: ntpd={m1['ntpd_1s_slew_sec']:.0f} s vs chrony={m1['chrony_1s_slew_sec']:.1f} s | "
        f"chronyc bound={m1['chrony_error_bound_ms']:.3f} ms | 8 ms asym bias={m1['ntp_asymmetric_8ms_bias_ms']:.1f} ms"
    )

    print("\n=== MODEL 2: Raft Leader Lease Safe Window (prod floor = 200 ms) ===")
    for r in data["model2_raft_lease"]["rows"]:
        st = "SAFE" if r["is_safe"] else "UNSAFE"
        print(
            f"  {r['label']:24s} | L={r['lease_ms']:4.0f}ms ppm={r['ppm']:3.0f} RTT={r['rtt_ms']:2.0f}ms GC={r['gc_ms']:3.0f}ms | "
            f"guard={r['drift_guard_ms']:.2f}ms | win={r['safe_window_ms']:+7.2f}ms -> {st}"
        )

    m3 = data["model3_truetime_hlc_fencing"]
    tt = m3["truetime"]
    print("\n=== MODEL 3: TrueTime 2*epsilon, HLC Guard & Fencing Token ===")
    print(
        f"  TrueTime eps={tt['epsilon_ms']:.0f} ms: s1={tt['s1_ms']:.0f} ms, wait=2*eps={tt['commit_wait_ms']:.0f} ms -> "
        f"unlock@{tt['t1_unlock_ms']:.0f} ms, T2.latest>={tt['t2_min_latest_ms']:.0f} ms > s1 ({tt['external_consistency_holds']})"
    )
    print(
        f"  HLC max_offset={m3['hlc']['max_offset_ms']:.0f} ms -> 80% exit@{m3['hlc']['crash_exit_threshold_ms']:.0f} ms | "
        f"Fencing #{m3['fencing_token']['zombie_token']} vs #{m3['fencing_token']['max_seen_token']} -> accepted={m3['fencing_token']['zombie_write_accepted']}"
    )


def selftest() -> None:
    data = compute_all()

    m1 = data["model1_clock_drift"]
    assert abs(m1["drift_20ppm_s_per_day"] - 1.728) < 1e-6
    assert abs(m1["drift_500ppm_s_per_day"] - 43.2) < 1e-6
    assert abs(m1["ntpd_1s_slew_sec"] - 2000.0) < 1e-6
    assert abs(m1["chrony_1s_slew_sec"] - 12.0) < 0.01
    assert abs(m1["chrony_error_bound_ms"] - 0.5245) < 1e-6

    rows = data["model2_raft_lease"]["rows"]
    expected = [947.60, 789.00, 449.00, 239.00, 49.50, -50.50]
    for r, exp in zip(rows, expected):
        assert abs(r["safe_window_ms"] - exp) < 0.01
    assert rows[3]["above_200ms_floor"] is True
    assert rows[4]["above_200ms_floor"] is False
    assert rows[5]["is_safe"] is False

    m3 = data["model3_truetime_hlc_fencing"]
    assert abs(m3["truetime"]["commit_wait_ms"] - 14.0) < 1e-9
    assert abs(m3["truetime"]["t1_unlock_ms"] - 21.0) < 1e-9
    assert m3["truetime"]["external_consistency_holds"] is True
    assert abs(m3["hlc"]["crash_exit_threshold_ms"] - 400.0) < 1e-9
    assert m3["fencing_token"]["zombie_write_accepted"] is False

    print("calc/07.py selftest: ALL PASS")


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
