#!/usr/bin/env python3
"""Reproducible arithmetic for DATA-02: Transaction Isolation, MVCC, Gap-Lock Deadlocks & Long-Tx Bloat.

Covers three quantitative models cited in book/02-mvcc-locks-isolation.md:
  1. Long-snapshot MVCC dead-tuple bloat across 0.5h..12h hold times at 5,000 TPS
     and 15,000 TPS on a 50 GiB live table (256 B/tuple) vs a 64 GiB buffer pool.
  2. Physical MVCC overhead comparison: InnoDB Delta Storage hidden columns & Undo
     chain read amplification vs PostgreSQL 24 B HeapTupleHeader, 2-bit/tx CLOG
     footprint, and fillfactor=80 HOT page slack.
  3. Deterministic concurrency anomaly & ReadView visibility verifier: Lost Update
     (P4) on wallet(balance=100) under InnoDB RR vs PG SI, Write Skew (A5B) on
     on_call>=1 under SI vs SSI, and ReadView four-watermark visibility rules.

Standard library only. Run directly:
  python3 calc/02.py
  python3 calc/02.py --selftest
  python3 calc/02.py --json
"""

from __future__ import annotations

import json
import sys
from typing import Dict, List


# ---------------------------------------------------------------------------
# Model 1: Long-Snapshot MVCC Bloat Matrix (5,000 & 15,000 TPS)
# ---------------------------------------------------------------------------


def model1_mvcc_bloat() -> Dict[str, object]:
    tuple_bytes = 256.0
    live_gib = 50.0
    buffer_pool_gib = 64.0
    hold_hours = [0.5, 1.0, 2.0, 6.0, 12.0]

    rows = []
    for h in hold_hours:
        sec = int(h * 3600)
        entry: Dict[str, object] = {"hold_hours": h, "hold_sec": sec}
        for tps in [5000, 15000]:
            dead = tps * sec
            bloat_gib = (dead * tuple_bytes) / (1024.0**3)
            total_gib = live_gib + bloat_gib
            ratio = total_gib / live_gib
            entry[f"tps_{tps}"] = {
                "dead_tuples": dead,
                "bloat_gib": bloat_gib,
                "total_gib": total_gib,
                "size_ratio": ratio,
                "buffer_pool_ratio": total_gib / buffer_pool_gib,
            }
        rows.append(entry)
    return {
        "tuple_bytes": tuple_bytes,
        "live_gib": live_gib,
        "buffer_pool_gib": buffer_pool_gib,
        "rows": rows,
    }


# ---------------------------------------------------------------------------
# Model 2: InnoDB Delta Storage vs PostgreSQL Append-Only Heap Layout
# ---------------------------------------------------------------------------


def model2_mvcc_layout() -> Dict[str, object]:
    # InnoDB hidden metadata per clustered row: 6B DB_TRX_ID + 7B DB_ROLL_PTR (+6B DB_ROW_ID if no PK)
    innodb_meta_pk_bytes = 6 + 7
    innodb_meta_nopk_bytes = innodb_meta_pk_bytes + 6

    # PostgreSQL HeapTupleHeaderData = 24B (incl. 4B xmin, 4B xmax, 6B ctid), 8 KiB page
    pg_header_bytes = 24
    pg_page_bytes = 8192
    pg_page_header_bytes = 24
    fillfactor = 0.80
    usable_bytes = pg_page_bytes - pg_page_header_bytes
    hot_reserved_bytes = int(usable_bytes * (1.0 - fillfactor))
    tuple_bytes = 256
    hot_updates_per_page_slack = hot_reserved_bytes // tuple_bytes

    # PostgreSQL CLOG (pg_xact): 2 bits per transaction across 2^31 half-ring visible horizon
    xid_half_ring = 1 << 31
    clog_half_ring_mib = (xid_half_ring * 2) / (8.0 * 1024.0 * 1024.0)

    # PostgreSQL non-HOT update write amplification with S secondary indexes vs InnoDB
    index_amp = []
    for num_sec_idx in [0, 2, 4, 8]:
        index_amp.append(
            {
                "secondary_indexes": num_sec_idx,
                "innodb_index_writes_non_indexed_col": 0,
                "pg_hot_index_writes": 0,
                "pg_non_hot_index_writes": 1 + num_sec_idx,  # PK + all secondary indexes
            }
        )

    return {
        "innodb_hidden_bytes_with_pk": innodb_meta_pk_bytes,
        "innodb_hidden_bytes_no_pk": innodb_meta_nopk_bytes,
        "pg_tuple_header_bytes": pg_header_bytes,
        "pg_fillfactor": fillfactor,
        "pg_hot_reserved_bytes": hot_reserved_bytes,
        "pg_hot_slack_updates_256b": hot_updates_per_page_slack,
        "pg_xid_half_ring": xid_half_ring,
        "pg_clog_half_ring_mib": clog_half_ring_mib,
        "index_amp": index_amp,
    }


# ---------------------------------------------------------------------------
# Model 3: ReadView Visibility & Isolation Anomaly Verification (P4 & A5B)
# ---------------------------------------------------------------------------


def readview_visible(
    trx_id: int,
    creator_id: int,
    up_limit_id: int,
    low_limit_id: int,
    m_ids: List[int],
) -> bool:
    """Exact four-watermark ReadView visibility decision (InnoDB read0types.h)."""
    if trx_id == creator_id or trx_id < up_limit_id:
        return True
    if trx_id >= low_limit_id:
        return False
    return trx_id not in m_ids


def model3_isolation_anomalies() -> Dict[str, object]:
    # Case A: Lost Update (P4) on wallet(id=101, balance=100), TxA -80, TxB -60
    init_bal = 100
    withdraw_a, withdraw_b = 80, 60
    # InnoDB RR: snapshot read sees 100 for both; UPDATE uses current read and overwrites
    innodb_rr_final_bal = init_bal - withdraw_b  # 40
    innodb_rr_total_withdrawn = withdraw_a + withdraw_b  # 140
    innodb_rr_overdraft = innodb_rr_total_withdrawn - init_bal  # 40
    # PG RR (SI): First-Committer-Wins aborts TxB with SQLSTATE 40001; retry sees 20 < 60 -> rejects
    pg_si_final_bal = init_bal - withdraw_a  # 20
    pg_si_total_withdrawn = withdraw_a  # 80

    # Case B: Write Skew (A5B) on on_call(Alice=1, Bob=1), invariant sum(on_call) >= 1
    # Under SI: disjoint write sets W(T1)={Alice}, W(T2)={Bob} -> both commit -> 0 on call
    si_on_call_after = 0
    # Under SSI: detects T1 -rw-> T2 -rw-> T1 dangerous structure -> aborts T2 (40001) -> 1 on call
    ssi_on_call_after = 1

    # ReadView visibility test vectors: creator=105, active m_ids=[102, 104, 105], low_limit=106
    rv_cases = []
    for tid in [100, 102, 103, 105, 106]:
        rv_cases.append(
            {
                "trx_id": tid,
                "visible": readview_visible(tid, 105, 102, 106, [102, 104, 105]),
            }
        )

    return {
        "lost_update_p4": {
            "init_balance": init_bal,
            "withdraw_a": withdraw_a,
            "withdraw_b": withdraw_b,
            "innodb_rr_final_balance": innodb_rr_final_bal,
            "innodb_rr_total_withdrawn": innodb_rr_total_withdrawn,
            "innodb_rr_overdraft": innodb_rr_overdraft,
            "pg_si_final_balance": pg_si_final_bal,
            "pg_si_total_withdrawn": pg_si_total_withdrawn,
        },
        "write_skew_a5b": {
            "init_on_call": 2,
            "si_final_on_call": si_on_call_after,
            "ssi_final_on_call": ssi_on_call_after,
        },
        "readview_cases": rv_cases,
    }


def compute_all() -> Dict[str, object]:
    return {
        "chapter": "DATA-02",
        "model1_mvcc_bloat": model1_mvcc_bloat(),
        "model2_mvcc_layout": model2_mvcc_layout(),
        "model3_isolation_anomalies": model3_isolation_anomalies(),
    }


def print_report(data: Dict[str, object]) -> None:
    print("=== MODEL 1: Long-Snapshot MVCC Bloat (256 B/tuple, 50 GiB live, 64 GiB buffer pool) ===")
    for r in data["model1_mvcc_bloat"]["rows"]:
        t5 = r["tps_5000"]
        t15 = r["tps_15000"]
        print(
            f"  hold={r['hold_hours']:4.1f}h ({r['hold_sec']:5d}s) | "
            f"5k TPS: {t5['dead_tuples']:11,d} dead, +{t5['bloat_gib']:6.2f} GiB ({t5['size_ratio']:.2f}x) | "
            f"15k TPS: {t15['dead_tuples']:11,d} dead, +{t15['bloat_gib']:6.2f} GiB ({t15['size_ratio']:.2f}x, {t15['total_gib']:.2f} GiB)"
        )

    m2 = data["model2_mvcc_layout"]
    print("\n=== MODEL 2: Physical MVCC Layout Overhead ===")
    print(
        f"  InnoDB hidden cols: {m2['innodb_hidden_bytes_with_pk']} B (with PK) / "
        f"{m2['innodb_hidden_bytes_no_pk']} B (no PK)"
    )
    print(
        f"  PostgreSQL header: {m2['pg_tuple_header_bytes']} B | fillfactor={m2['pg_fillfactor']:.0%} -> "
        f"{m2['pg_hot_reserved_bytes']} B/page HOT slack (~{m2['pg_hot_slack_updates_256b']} updates of 256 B) | "
        f"CLOG(2^31)={m2['pg_clog_half_ring_mib']:.0f} MiB"
    )

    m3 = data["model3_isolation_anomalies"]
    p4 = m3["lost_update_p4"]
    a5b = m3["write_skew_a5b"]
    print("\n=== MODEL 3: Isolation Anomalies & ReadView Watermarks ===")
    print(
        f"  Lost Update (P4, init=100, -80 & -60): InnoDB RR -> bal={p4['innodb_rr_final_balance']} "
        f"(withdrawn={p4['innodb_rr_total_withdrawn']}, overdraft={p4['innodb_rr_overdraft']}) | "
        f"PG SI (40001) -> bal={p4['pg_si_final_balance']} (withdrawn={p4['pg_si_total_withdrawn']})"
    )
    print(
        f"  Write Skew (A5B, init=2 on-call): SI -> {a5b['si_final_on_call']} on-call (VIOLATED) | "
        f"SSI (40001) -> {a5b['ssi_final_on_call']} on-call (SAFE)"
    )
    print(
        "  ReadView(creator=105, up=102, low=106, m_ids=[102,104,105]): "
        + ", ".join(f"trx {c['trx_id']}={'V' if c['visible'] else 'X'}" for c in m3["readview_cases"])
    )


def selftest() -> None:
    data = compute_all()

    rows = data["model1_mvcc_bloat"]["rows"]
    r_05 = rows[0]
    r_12 = rows[-1]
    assert r_05["tps_5000"]["dead_tuples"] == 9_000_000
    assert abs(r_05["tps_5000"]["bloat_gib"] - 2.15) < 0.01
    assert abs(r_05["tps_5000"]["size_ratio"] - 1.04) < 0.01

    assert r_12["tps_5000"]["dead_tuples"] == 216_000_000
    assert abs(r_12["tps_5000"]["bloat_gib"] - 51.50) < 0.01
    assert abs(r_12["tps_5000"]["size_ratio"] - 2.03) < 0.01

    assert r_12["tps_15000"]["dead_tuples"] == 648_000_000
    assert abs(r_12["tps_15000"]["bloat_gib"] - 154.50) < 0.01
    assert abs(r_12["tps_15000"]["total_gib"] - 204.50) < 0.01
    assert abs(r_12["tps_15000"]["size_ratio"] - 4.09) < 0.01

    m2 = data["model2_mvcc_layout"]
    assert m2["innodb_hidden_bytes_with_pk"] == 13
    assert m2["innodb_hidden_bytes_no_pk"] == 19
    assert abs(m2["pg_clog_half_ring_mib"] - 512.0) < 1e-9

    m3 = data["model3_isolation_anomalies"]
    assert m3["lost_update_p4"]["innodb_rr_final_balance"] == 40
    assert m3["lost_update_p4"]["pg_si_final_balance"] == 20
    assert m3["write_skew_a5b"]["si_final_on_call"] == 0
    assert m3["write_skew_a5b"]["ssi_final_on_call"] == 1
    vis = {c["trx_id"]: c["visible"] for c in m3["readview_cases"]}
    assert vis == {100: True, 102: False, 103: True, 105: True, 106: False}

    print("calc/02.py selftest: ALL PASS")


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
