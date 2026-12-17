#!/usr/bin/env python3
"""Reproducible arithmetic for DATA-19: Lakehouse & Training Corpus (Parquet/Lance RAF, Iceberg Small Files & MinHash LSH).

Covers three quantitative models cited in book/19-lakehouse-training-data.md:
  1. Multimodal 256 KiB random-sampling read amplification (Parquet 25.6 MiB page =
     102.4x -> 40.0 GiB/s @ 1,600 img/s vs MDS 64x, small-page Parquet 16x, Lance 1.0x)
     plus Parquet Row-Group Bloom Filter (1M @ 1% = 1.1 MiB; 100M @ 1% = 114.3 MiB).
  2. Iceberg 60 s micro-batch small-file explosion (256 subtasks x 32 buckets x 1,440/d
     = 11,796,480 files/d, avg 1.54 MiB for 17.3 TiB/d, 4,800 manifests in 80 h).
  3. MinHash LSH S-curve (K=128: b=16,r=8 inflection 0.707 vs b=32,r=4 inflection 0.420),
     100 TB Shuffle fragmentation (10^8 x 1.0 MB vs 10,000 x 10 GB), 10,000-bucket
     Zipf s=1.2 skew (1,855.23x vs 1.43x), and Feistel O(1) bijection verification.

Standard library only. Run directly:
  python3 calc/19.py
  python3 calc/19.py --selftest
  python3 calc/19.py --json
"""

from __future__ import annotations

import hashlib
import json
import math
import struct
import sys
from typing import Dict, List


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------


def harmonic_generalized(n: int, s: float) -> float:
    m = min(n, 4096)
    head = sum(k ** (-s) for k in range(1, m + 1))
    if n <= m:
        return head
    kf, mf = float(n), float(m)
    return (
        head
        + (kf ** (1.0 - s) - mf ** (1.0 - s)) / (1.0 - s)
        + 0.5 * (kf ** (-s) - mf ** (-s))
        - (s / 12.0) * (kf ** (-s - 1.0) - mf ** (-s - 1.0))
    )


def feistel_permute(idx: int, n: int, seed: int, epoch: int, rounds: int = 4) -> int:
    if n == 1:
        return 0
    k = max(1, ((n - 1).bit_length() + 1) // 2)
    mask = (1 << k) - 1
    x = idx
    while True:
        left, right = (x >> k) & mask, x & mask
        for r in range(rounds):
            digest = hashlib.blake2b(
                struct.pack("<QQII", seed, epoch, r, right), digest_size=8
            ).digest()
            prf = struct.unpack("<Q", digest)[0] & mask
            left, right = right, left ^ prf
        x = (left << k) | right
        if x < n:
            return x


# ---------------------------------------------------------------------------
# Model 1: Multimodal Point-Read Amplification & Parquet Bloom Filter
# ---------------------------------------------------------------------------


def model1_raf_and_bloom() -> Dict[str, object]:
    payload_mib = 0.25  # 256 KiB
    layouts = [
        ("Parquet default 100-row page", 25.6),
        ("MDS cold shard (16 MiB)", 16.0),
        ("Parquet small page (4 MiB)", 4.0),
        ("Lance offset direct", 0.25),
    ]
    rows = [
        {"layout": name, "read_mib": rd, "raf_x": rd / payload_mib}
        for name, rd in layouts
    ]
    # 8-GPU node at 1,600 images/s (400 MiB/s net) under 102.4x Parquet RAF
    net_mib_s = 1600.0 * payload_mib  # 400 MiB/s
    raw_parquet_gib_s = (net_mib_s * (25.6 / payload_mib)) / 1024.0  # 40.0 GiB/s

    ln2 = math.log(2.0)
    bpk = -math.log(0.01) / (ln2 * ln2)
    k = round(bpk * ln2)
    bloom_1m_mib = (1_000_000 * bpk) / (8.0 * 1024.0 * 1024.0)
    bloom_100m_mib = (100_000_000 * bpk) / (8.0 * 1024.0 * 1024.0)
    actual_fp_pct = ((1.0 - math.exp(-k / bpk)) ** k) * 100.0

    return {
        "payload_mib": payload_mib,
        "layouts": rows,
        "net_8gpu_mib_s": net_mib_s,
        "parquet_8gpu_raw_gib_s": raw_parquet_gib_s,
        "bloom_1pct": {
            "bits_per_key": bpk,
            "hash_k": k,
            "rg_1m_mib": bloom_1m_mib,
            "rg_1m_pct_of_128mib": (bloom_1m_mib / 128.0) * 100.0,
            "corpus_100m_mib": bloom_100m_mib,
            "actual_fp_pct": actual_fp_pct,
        },
    }


# ---------------------------------------------------------------------------
# Model 2: Iceberg 60 s Micro-Batch Small-File Storm
# ---------------------------------------------------------------------------


def model2_iceberg_small_files() -> Dict[str, object]:
    subtasks, buckets, ckpt_s = 256, 32, 60
    writers_per_commit = subtasks * buckets  # 8,192
    commits_per_day = 86400 // ckpt_s  # 1,440
    files_per_day = writers_per_commit * commits_per_day  # 11,796,480
    daily_tib = 17.3
    avg_file_mib = (daily_tib * 1024.0 * 1024.0) / files_per_day
    manifests_80h = (80 * 3600) // ckpt_s  # 4,800
    return {
        "writers_per_commit": writers_per_commit,
        "commits_per_day": commits_per_day,
        "files_per_day": files_per_day,
        "daily_tib": daily_tib,
        "avg_file_mib": avg_file_mib,
        "target_file_mib": 512.0,
        "manifests_80h": manifests_80h,
        "orphan_safe_window_h": 72,
    }


# ---------------------------------------------------------------------------
# Model 3: MinHash LSH S-Curve, 100 TB Shuffle Skew & Feistel O(1) Bijection
# ---------------------------------------------------------------------------


def model3_lsh_shuffle_feistel() -> Dict[str, object]:
    s_grid = [0.2, 0.4, 0.6, 0.7, 0.8, 0.9, 1.0]
    curves = {}
    for label, b, r in [("b16_r8", 16, 8), ("b32_r4", 32, 4)]:
        inflection = (1.0 / b) ** (1.0 / r)
        probs = {
            f"{s:.1f}": (1.0 - (1.0 - s**r) ** b) * 100.0 for s in s_grid
        }
        curves[label] = {"b": b, "r": r, "inflection": inflection, "probs_pct": probs}

    # 100 TB Shuffle: 10k x 10k -> 10^8 blocks of 1.0 MB vs Celeborn 10,000 x 10 GB
    maps, reduces, total_tb = 10_000, 10_000, 100.0
    pull_blocks = maps * reduces
    pull_block_mb = (total_tb * 1e6) / pull_blocks  # 1.0 MB
    push_file_gb = (total_tb * 1e3) / reduces  # 10.0 GB

    # 10,000-bucket Zipf s=1.2 vs uniform s=0.0 at 1,000,000 QPS, 10,000,000 keys
    shards, total_qps, num_keys = 10_000, 1_000_000.0, 10_000_000
    mean_qps = total_qps / shards
    top_qps = total_qps / harmonic_generalized(num_keys, 1.2)
    hot_zipf = top_qps + (total_qps - top_qps) / shards
    hot_unif = mean_qps + math.sqrt(2.0 * mean_qps * math.log(shards))

    # randperm(10^9) int64 memory vs Feistel bijection test on n=1000
    randperm_1b_gib = (1_000_000_000 * 8.0) / (1024.0**3)
    perm_n = 1000
    mapped = [feistel_permute(i, perm_n, seed=42, epoch=1) for i in range(perm_n)]
    feistel_bijection_ok = len(set(mapped)) == perm_n and min(mapped) == 0 and max(mapped) == perm_n - 1

    return {
        "lsh_curves": curves,
        "shuffle_100tb": {
            "pull_blocks": pull_blocks,
            "pull_block_mb": pull_block_mb,
            "push_files": reduces,
            "push_file_gb": push_file_gb,
            "zipf_1_2_hottest": hot_zipf,
            "zipf_1_2_skew_x": hot_zipf / mean_qps,
            "uniform_hottest": hot_unif,
            "uniform_skew_x": hot_unif / mean_qps,
        },
        "feistel_vs_randperm": {
            "randperm_1b_int64_gib": randperm_1b_gib,
            "feistel_test_n": perm_n,
            "feistel_bijection_ok": feistel_bijection_ok,
        },
    }


def compute_all() -> Dict[str, object]:
    return {
        "chapter": "DATA-19",
        "model1_raf_and_bloom": model1_raf_and_bloom(),
        "model2_iceberg_small_files": model2_iceberg_small_files(),
        "model3_lsh_shuffle_feistel": model3_lsh_shuffle_feistel(),
    }


def print_report(data: Dict[str, object]) -> None:
    m1 = data["model1_raf_and_bloom"]
    bl = m1["bloom_1pct"]
    print("=== MODEL 1: Multimodal 256 KiB Random-Sampling RAF & Row-Group Bloom ===")
    for r in m1["layouts"]:
        print(f"  {r['layout']:30s} | read={r['read_mib']:5.2f} MiB | RAF={r['raf_x']:5.1f}x")
    print(
        f"  8-GPU @1,600 img/s ({m1['net_8gpu_mib_s']:.0f} MiB/s net) -> Parquet raw={m1['parquet_8gpu_raw_gib_s']:.1f} GiB/s | "
        f"Bloom 1M@1%={bl['rg_1m_mib']:.2f} MiB ({bl['rg_1m_pct_of_128mib']:.2f}% of 128 MiB)"
    )

    m2 = data["model2_iceberg_small_files"]
    print("\n=== MODEL 2: Iceberg 60 s Micro-Batch Small-File Storm ===")
    print(
        f"  256 x 32 = {m2['writers_per_commit']:,} slots/commit x {m2['commits_per_day']:,}/d = "
        f"{m2['files_per_day']:,} files/d (avg {m2['avg_file_mib']:.2f} MiB) | 80 h = {m2['manifests_80h']:,} manifests"
    )

    m3 = data["model3_lsh_shuffle_feistel"]
    sh = m3["shuffle_100tb"]
    fr = m3["feistel_vs_randperm"]
    print("\n=== MODEL 3: MinHash LSH S-Curve, 100 TB Shuffle & Feistel O(1) Bijection ===")
    for k, c in m3["lsh_curves"].items():
        p = c["probs_pct"]
        print(
            f"  {k} (s*={c['inflection']:.3f}): s=0.4->{p['0.4']:4.1f}% | s=0.6->{p['0.6']:4.1f}% | "
            f"s=0.7->{p['0.7']:4.1f}% | s=0.8->{p['0.8']:4.1f}%"
        )
    print(
        f"  100 TB Shuffle: pull={sh['pull_blocks']:,} x {sh['pull_block_mb']:.1f} MB vs Celeborn {sh['push_files']:,} x {sh['push_file_gb']:.0f} GB | "
        f"Zipf skew={sh['zipf_1_2_skew_x']:,.2f}x vs unif={sh['uniform_skew_x']:.2f}x"
    )
    print(
        f"  randperm(10^9)={fr['randperm_1b_int64_gib']:.2f} GiB | Feistel bijection (n={fr['feistel_test_n']}): {fr['feistel_bijection_ok']}"
    )


def selftest() -> None:
    data = compute_all()

    m1 = data["model1_raf_and_bloom"]
    by_l = {r["layout"]: r["raf_x"] for r in m1["layouts"]}
    assert abs(by_l["Parquet default 100-row page"] - 102.4) < 1e-6
    assert abs(by_l["MDS cold shard (16 MiB)"] - 64.0) < 1e-6
    assert abs(by_l["Parquet small page (4 MiB)"] - 16.0) < 1e-6
    assert abs(by_l["Lance offset direct"] - 1.0) < 1e-6
    assert abs(m1["parquet_8gpu_raw_gib_s"] - 40.0) < 1e-6
    assert abs(m1["bloom_1pct"]["rg_1m_mib"] - 1.14) < 0.05
    assert abs(m1["bloom_1pct"]["corpus_100m_mib"] - 114.3) < 0.1

    m2 = data["model2_iceberg_small_files"]
    assert m2["files_per_day"] == 11_796_480
    assert abs(m2["avg_file_mib"] - 1.54) < 0.01
    assert m2["manifests_80h"] == 4800

    m3 = data["model3_lsh_shuffle_feistel"]
    c16 = m3["lsh_curves"]["b16_r8"]
    c32 = m3["lsh_curves"]["b32_r4"]
    assert abs(c16["inflection"] - 0.707) < 0.001
    assert abs(c16["probs_pct"]["0.4"] - 1.0) < 0.1
    assert abs(c16["probs_pct"]["0.6"] - 23.7) < 0.1
    assert abs(c16["probs_pct"]["0.7"] - 61.3) < 0.1
    assert abs(c16["probs_pct"]["0.8"] - 94.7) < 0.1
    assert abs(c32["inflection"] - 0.420) < 0.001
    assert abs(c32["probs_pct"]["0.2"] - 5.0) < 0.1
    assert abs(c32["probs_pct"]["0.4"] - 56.4) < 0.1
    assert abs(c32["probs_pct"]["0.6"] - 98.8) < 0.1
    assert abs(m3["shuffle_100tb"]["zipf_1_2_hottest"] - 185523.2) < 0.1
    assert abs(m3["shuffle_100tb"]["zipf_1_2_skew_x"] - 1855.23) < 0.01
    assert abs(m3["shuffle_100tb"]["uniform_hottest"] - 142.9) < 0.1
    assert abs(m3["feistel_vs_randperm"]["randperm_1b_int64_gib"] - 7.45) < 0.01
    assert m3["feistel_vs_randperm"]["feistel_bijection_ok"] is True

    print("calc/19.py selftest: ALL PASS")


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
