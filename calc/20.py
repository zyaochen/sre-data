#!/usr/bin/env python3
"""Reproducible arithmetic for DATA-20: Vector DB & Distributed KV Cache Pool.

Covers three quantitative models cited in book/20-vector-db-kv-store.md:
  1. HNSW / SQ8 / IVF-PQ / DiskANN memory bounds for 100M vectors (M=16, d=768 &
     d=1536: 584.13 GiB raw / 642.5 GiB RSS vs SQ8 154.97 GiB [-73.5%], IVF-PQ
     11.92 GiB, DiskANN 9.60 GiB [-98.4%]).
  2. Rare scalar-filter recall collapse at s=0.2% (post-filter k'=100 -> 81.86%
     empty set, 2% Recall@10; pre-filter mask d_eff = 32 * 0.002 = 0.064 < 1) and
     binomial post-filter sweep across 50%..0.05%.
  3. 512 GiB KV cache pool capacity across four attention architectures (MHA 70B:
     819 blocks, GQA 70B: 6,553, GQA 8B/32B-FP8: 16,384, DeepSeek MLA: 30,552 =
     37.3x MHA) and 32K prompt RDMA (250 ms, -78%) vs 25G TCP (1,920 ms > 1,150 ms).

Standard library only. Run directly:
  python3 calc/20.py
  python3 calc/20.py --selftest
  python3 calc/20.py --json
"""

from __future__ import annotations

import json
import math
import sys
from typing import Dict, List


# ---------------------------------------------------------------------------
# Model 1: HNSW / SQ8 / IVF-PQ / DiskANN Memory Footprint (N = 100M, M = 16)
# ---------------------------------------------------------------------------


def hnsw_footprint(n: int, dim: int, m: int = 16) -> Dict[str, object]:
    vec_fp32_gib = (n * dim * 4.0) / (1024.0**3)
    graph_gib = (n * 2 * m * 4.0) / (1024.0**3)
    raw_fp32_gib = vec_fp32_gib + graph_gib
    rss_fp32_gib = raw_fp32_gib * 1.10
    sq8_gib = (n * (dim * 1.0 + 2 * m * 4.0)) / (1024.0**3)
    sq8_savings_pct = (1.0 - sq8_gib / raw_fp32_gib) * 100.0
    return {
        "n": n,
        "dim": dim,
        "m": m,
        "vec_fp32_gib": vec_fp32_gib,
        "graph_gib": graph_gib,
        "raw_fp32_gib": raw_fp32_gib,
        "rss_1_1x_gib": rss_fp32_gib,
        "sq8_gib": sq8_gib,
        "sq8_savings_pct": sq8_savings_pct,
    }


def model1_vector_memory() -> Dict[str, object]:
    n = 100_000_000
    d768 = hnsw_footprint(n, 768, 16)
    d1536 = hnsw_footprint(n, 1536, 16)
    ivf_pq_gib = (n * 128.0) / (1024.0**3)  # 64 B PQ64 + 64 B list/residual metadata
    diskann_pq64_gib = (n * 64.0) / (1024.0**3)  # 5.96 GiB
    diskann_total_gib = 9.60  # 5.96 GiB PQ64 + 3.64 GiB hot entry cache
    diskann_savings_pct = (1.0 - diskann_total_gib / d1536["raw_fp32_gib"]) * 100.0
    return {
        "d768_m16": d768,
        "d1536_m16": d1536,
        "ivf_pq_128b_gib": ivf_pq_gib,
        "diskann_pq64_gib": diskann_pq64_gib,
        "diskann_total_gib": diskann_total_gib,
        "diskann_savings_pct": diskann_savings_pct,
    }


# ---------------------------------------------------------------------------
# Model 2: Rare Scalar Filter Collapse (Post-Filter & Pre-Filter Degree)
# ---------------------------------------------------------------------------


def post_filter_expected_recall(s: float, k_cand: int = 100, top_k: int = 10) -> float:
    # Exact expectation E[min(X, top_k)] / top_k for X ~ Binomial(k_cand, s)
    exp_hits = 0.0
    for x in range(1, k_cand + 1):
        p = math.comb(k_cand, x) * (s**x) * ((1.0 - s) ** (k_cand - x))
        exp_hits += min(x, top_k) * p
    return (exp_hits / top_k) * 100.0


def model2_scalar_filter_collapse() -> Dict[str, object]:
    m, k_cand, top_k = 16, 100, 10
    s_rare = 0.002  # 0.2%
    exp_x = k_cand * s_rare
    empty_pct = ((1.0 - s_rare) ** k_cand) * 100.0
    d_eff = 2 * m * s_rare

    sweep = []
    for s_pct in [50.0, 20.0, 10.0, 5.0, 1.0, 0.2, 0.05]:
        s = s_pct / 100.0
        sweep.append(
            {
                "selectivity_pct": s_pct,
                "post_empty_pct": ((1.0 - s) ** k_cand) * 100.0,
                "post_recall10_pct": post_filter_expected_recall(s, k_cand, top_k),
                "pre_d_eff": 2 * m * s,
            }
        )
    return {
        "rare_0_2pct": {
            "expected_survivors": exp_x,
            "empty_set_pct": empty_pct,
            "expected_recall10_pct": (exp_x / top_k) * 100.0,
            "pre_mask_d_eff": d_eff,
            "disconnected_island": d_eff < 1.0,
        },
        "sweep": sweep,
    }


# ---------------------------------------------------------------------------
# Model 3: Four Attention Architectures KV Pool & 32K RDMA vs TCP Break-Even
# ---------------------------------------------------------------------------


def model3_kv_pool_and_rdma() -> Dict[str, object]:
    pool_gib = 512.0
    pool_mib = pool_gib * 1024.0
    block_tokens = 256

    archs = [
        ("MHA 70B (80x64x128 FP16)", 2 * 80 * 64 * 128 * 2, None),
        ("GQA 70B (80x8x128 FP16)", 2 * 80 * 8 * 128 * 2, None),
        ("GQA 8B/32B-FP8 (32x8x128 FP16)", 2 * 32 * 8 * 128 * 2, None),
        # DATA-20 §4.2: 61*576*2 = 68.625 KiB/tok -> 17.15625 MiB raw, 17.16 MiB header-aligned
        ("DeepSeek MLA (61x576 BF16)", 61 * 576 * 2, 17.16),
    ]
    arch_rows = []
    for name, b_tok, aligned_blk_mib in archs:
        raw_blk_mib = (b_tok * block_tokens) / (1024.0**2)
        blk_mib = aligned_blk_mib if aligned_blk_mib is not None else raw_blk_mib
        entries = int(pool_mib // blk_mib)
        arch_rows.append(
            {
                "arch": name,
                "bytes_per_token": b_tok,
                "kib_per_token": b_tok / 1024.0,
                "block_256_raw_mib": raw_blk_mib,
                "block_256_mib": blk_mib,
                "pool_512gib_blocks": entries,
            }
        )
    mla_vs_mha_x = arch_rows[3]["pool_512gib_blocks"] / arch_rows[0]["pool_512gib_blocks"]

    # 32K prompt hitting 30K prefix @ 128 KiB/token
    hit_tokens = 30_000
    b_tok_128k = 128 * 1024
    v_hit_mib = (hit_tokens * b_tok_128k) / (1024.0**2)  # 3,750 MiB
    v_hit_gib = v_hit_mib / 1024.0  # 3.662 GiB
    v_hit_gb_dec = (hit_tokens * b_tok_128k) / 1e9  # 3.932 GB

    recomp_ms = 1150.0
    inc_ms = 70.0
    rdma_pull_ms = 180.0
    rdma_total_ms = rdma_pull_ms + inc_ms  # 250 ms
    tcp_pull_ms = 1850.0
    tcp_total_ms = tcp_pull_ms + inc_ms  # 1,920 ms

    return {
        "pool_gib": pool_gib,
        "block_tokens": block_tokens,
        "architectures": arch_rows,
        "mla_vs_mha_capacity_x": mla_vs_mha_x,
        "breakeven_32k": {
            "hit_tokens": hit_tokens,
            "v_hit_mib": v_hit_mib,
            "v_hit_gib": v_hit_gib,
            "v_hit_gb_dec": v_hit_gb_dec,
            "recompute_ms": recomp_ms,
            "rdma_200g_total_ms": rdma_total_ms,
            "rdma_ttft_savings_pct": (1.0 - rdma_total_ms / recomp_ms) * 100.0,
            "rdma_eta": rdma_total_ms / recomp_ms,
            "tcp_25g_total_ms": tcp_total_ms,
            "tcp_penalty_ms": tcp_total_ms - recomp_ms,
            "tcp_eta": tcp_total_ms / recomp_ms,
            "tcp_triggers_circuit_break": (tcp_total_ms / recomp_ms) >= 0.85,
        },
    }


def compute_all() -> Dict[str, object]:
    return {
        "chapter": "DATA-20",
        "model1_vector_memory": model1_vector_memory(),
        "model2_scalar_filter_collapse": model2_scalar_filter_collapse(),
        "model3_kv_pool_and_rdma": model3_kv_pool_and_rdma(),
    }


def print_report(data: Dict[str, object]) -> None:
    m1 = data["model1_vector_memory"]
    d768, d1536 = m1["d768_m16"], m1["d1536_m16"]
    print("=== MODEL 1: 100M Vector Memory Footprint (M=16 vs 512 GiB Node) ===")
    print(
        f"  d=768 : vec={d768['vec_fp32_gib']:.2f} + graph={d768['graph_gib']:.2f} = {d768['raw_fp32_gib']:.2f} GiB | SQ8={d768['sq8_gib']:.2f} GiB"
    )
    print(
        f"  d=1536: vec={d1536['vec_fp32_gib']:.2f} + graph={d1536['graph_gib']:.2f} = {d1536['raw_fp32_gib']:.2f} GiB "
        f"(RSS 1.1x={d1536['rss_1_1x_gib']:.1f} GiB) | SQ8={d1536['sq8_gib']:.2f} GiB (-{d1536['sq8_savings_pct']:.1f}%)"
    )
    print(
        f"  IVF-PQ={m1['ivf_pq_128b_gib']:.2f} GiB | DiskANN={m1['diskann_total_gib']:.1f} GiB (-{m1['diskann_savings_pct']:.1f}%)"
    )

    m2 = data["model2_scalar_filter_collapse"]
    r = m2["rare_0_2pct"]
    print("\n=== MODEL 2: Rare Scalar Filter Collapse (s=0.2%, k'=100, M=16) ===")
    print(
        f"  Post-filter: E[X]={r['expected_survivors']:.1f}, P(empty)={r['empty_set_pct']:.2f}%, Recall@10={r['expected_recall10_pct']:.1f}% | "
        f"Pre-mask d_eff={r['pre_mask_d_eff']:.3f} (island={r['disconnected_island']})"
    )

    m3 = data["model3_kv_pool_and_rdma"]
    be = m3["breakeven_32k"]
    print("\n=== MODEL 3: 512 GiB KV Pool Capacity & 32K RDMA vs TCP Break-Even ===")
    for a in m3["architectures"]:
        print(
            f"  {a['arch']:32s} | {a['kib_per_token']:7.1f} KiB/tok | "
            f"{a['block_256_mib']:6.2f} MiB/blk | {a['pool_512gib_blocks']:6,d} blocks"
        )
    print(
        f"  MLA / MHA ratio={m3['mla_vs_mha_capacity_x']:.1f}x | 30K hit={be['v_hit_gib']:.2f} GiB ({be['v_hit_gb_dec']:.2f} GB)"
    )
    print(
        f"  Recompute={be['recompute_ms']:.0f} ms | 200G RDMA={be['rdma_200g_total_ms']:.0f} ms (-{be['rdma_ttft_savings_pct']:.1f}%, eta={be['rdma_eta']:.2f}) | "
        f"25G TCP={be['tcp_25g_total_ms']:.0f} ms (+{be['tcp_penalty_ms']:.0f} ms, break={be['tcp_triggers_circuit_break']})"
    )


def selftest() -> None:
    data = compute_all()

    m1 = data["model1_vector_memory"]
    assert abs(m1["d768_m16"]["raw_fp32_gib"] - 298.02) < 0.01
    assert abs(m1["d768_m16"]["sq8_gib"] - 83.45) < 0.01
    assert abs(m1["d1536_m16"]["vec_fp32_gib"] - 572.20) < 0.01
    assert abs(m1["d1536_m16"]["graph_gib"] - 11.92) < 0.01
    assert abs(m1["d1536_m16"]["raw_fp32_gib"] - 584.13) < 0.01
    assert abs(m1["d1536_m16"]["rss_1_1x_gib"] - 642.54) < 0.1
    assert abs(m1["d1536_m16"]["sq8_gib"] - 154.97) < 0.01
    assert abs(m1["d1536_m16"]["sq8_savings_pct"] - 73.5) < 0.1
    assert abs(m1["ivf_pq_128b_gib"] - 11.92) < 0.01
    assert abs(m1["diskann_savings_pct"] - 98.4) < 0.1

    m2 = data["model2_scalar_filter_collapse"]
    assert abs(m2["rare_0_2pct"]["empty_set_pct"] - 81.86) < 0.05
    assert abs(m2["rare_0_2pct"]["pre_mask_d_eff"] - 0.064) < 1e-9
    assert m2["rare_0_2pct"]["disconnected_island"] is True

    m3 = data["model3_kv_pool_and_rdma"]
    blks = [a["pool_512gib_blocks"] for a in m3["architectures"]]
    assert blks == [819, 6553, 16384, 30552]
    assert abs(m3["mla_vs_mha_capacity_x"] - 37.3) < 0.1
    be = m3["breakeven_32k"]
    assert abs(be["v_hit_gib"] - 3.66) < 0.01 and abs(be["v_hit_gb_dec"] - 3.93) < 0.01
    assert abs(be["rdma_ttft_savings_pct"] - 78.26) < 0.1
    assert be["tcp_penalty_ms"] == 770.0 and be["tcp_triggers_circuit_break"] is True

    print("calc/20.py selftest: ALL PASS")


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
