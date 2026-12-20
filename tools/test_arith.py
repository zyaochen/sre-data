"""Unit tests for tools/arith.py: python3 -m unittest discover -s tools"""

import io
import math
import unittest
from contextlib import redirect_stdout

import arith


class ArithTest(unittest.TestCase):
    def test_group1_storage_engine_and_amplification(self):
        fanout, leaves, height, int_gib, iops = arith.btree_stats(
            100_000_000, 16.0, 200.0, 24.0, 0.7, 10000.0, 95.0
        )
        self.assertEqual(fanout, 477)
        self.assertEqual(leaves, 1_754_386)
        self.assertEqual(height, 4)
        self.assertAlmostEqual(int_gib, 0.0562592, places=6)
        self.assertAlmostEqual(iops, 500.0)

        wl, sl, wt, st = arith.lsm_amplification(4, 10.0, 1.0)
        self.assertAlmostEqual(wl, 32.0)
        self.assertAlmostEqual(sl, 10.0 / 9.0)
        self.assertAlmostEqual(wt, 5.0)
        self.assertAlmostEqual(st, 10.0)

        stps, gtps, mib = arith.wal_group_commit(2.0, 32, 512.0)
        self.assertAlmostEqual(stps, 500.0)
        self.assertAlmostEqual(gtps, 16000.0)
        self.assertAlmostEqual(mib, 7.8125)

        dead, bloat, ratio = arith.mvcc_bloat_stats(5000.0, 1800.0, 256.0, 50.0)
        self.assertEqual(dead, 9_000_000.0)
        self.assertAlmostEqual(bloat, 2.1457672, places=5)
        self.assertAlmostEqual(ratio, 1.0429153, places=5)

    def test_group2_pools_pitr_and_bitrot(self):
        # M/M/1 special case (c=1) matches analytical rho / (1 - rho) * S
        act1, util1, ec1, w1, tot1 = arith.pool_sizing(170.0, 5.0, 1)
        self.assertAlmostEqual(act1, 0.85)
        self.assertAlmostEqual(util1, 85.0)
        self.assertAlmostEqual(ec1, 0.85)
        self.assertAlmostEqual(w1, 28.3333333, places=5)
        self.assertAlmostEqual(tot1, 33.3333333, places=5)

        act32, util32, ec32, w32, tot32 = arith.pool_sizing(4000.0, 5.0, 32)
        self.assertAlmostEqual(act32, 20.0)
        self.assertAlmostEqual(util32, 62.5)
        self.assertTrue(0.0 < ec32 < 0.2)
        self.assertAlmostEqual(tot32, 5.0 + w32)
        with self.assertRaises(ValueError):
            arith.pool_sizing(4000.0, 10.0, 32)

        rs, rps, cs, tmin = arith.pitr_rto(2048.0, 512.0, 128.0, 64.0, 8.0)
        self.assertAlmostEqual(rs, 4096.0)
        self.assertAlmostEqual(rps, 2048.0)
        self.assertAlmostEqual(cs, 877.7142857, places=4)
        self.assertAlmostEqual(tmin, 117.0285714, places=4)
        with self.assertRaises(ValueError):
            arith.pitr_rto(100.0, 512.0, 10.0, 32.0, 32.0)

        bits, lam, prob = arith.bitrot_ure_prob(48.0, 14.0)
        self.assertAlmostEqual(bits, 3.84e14)
        self.assertAlmostEqual(lam, 3.84)
        self.assertAlmostEqual(prob, 1.0 - math.exp(-3.84), places=9)

    def test_group3_quorum_raft_lease_and_etcd_quota(self):
        strict, ov, wt, rt, wu, ru = arith.quorum_availability(5, 3, 3, 99.9)
        self.assertTrue(strict)
        self.assertEqual(ov, 1)
        self.assertEqual(wt, 2)
        self.assertEqual(rt, 2)
        # 5-node majority unavailability = q^5 + 5*p*q^4 + 10*p^2*q^3
        self.assertAlmostEqual(wu, 9.985006e-9, places=14)
        self.assertAlmostEqual(ru, wu)

        strict_weak, ov_weak, *_ = arith.quorum_availability(5, 2, 2, 99.9)
        self.assertFalse(strict_weak)
        self.assertEqual(ov_weak, 0)

        guard, win_ok, is_ok = arith.raft_lease_bound(1000.0, 500.0, 10.0, 200.0)
        self.assertAlmostEqual(guard, 0.9995002, places=5)
        self.assertAlmostEqual(win_ok, 789.0004998, places=5)
        self.assertTrue(is_ok)

        _, win_bad, is_bad = arith.raft_lease_bound(1000.0, 500.0, 10.0, 1200.0)
        self.assertLess(win_bad, 0.0)
        self.assertFalse(is_bad)

        g_min, revs, hrs = arith.etcd_quota_tte(2000.0, 1024.0, 8.0, 1.25)
        self.assertAlmostEqual(g_min, 146.484375)
        self.assertEqual(revs, 6_710_886)
        self.assertAlmostEqual(hrs, 0.9320676, places=5)

    def test_group4_replication_sharding_and_online_ddl(self):
        btx, esec, psec, pmin, cmin = arith.replication_lag(
            8000.0, 2000.0, 10.0, 1000.0
        )
        self.assertAlmostEqual(btx, 3_600_000.0)
        self.assertAlmostEqual(esec, 450.0)
        self.assertAlmostEqual(psec, 1800.0)
        self.assertAlmostEqual(pmin, 40.0)
        self.assertAlmostEqual(cmin, 60.0)
        self.assertEqual(arith.replication_lag(1500.0, 2000.0, 10.0), (0.0,) * 5)

        mq, hq, sk = arith.shard_skew(64, 128000.0, 1.2, 100000)
        self.assertAlmostEqual(mq, 2000.0)
        self.assertGreater(sk, 13.0)
        self.assertAlmostEqual(hq / mq, sk)

        mq0, hq0, sk0 = arith.shard_skew(64, 128000.0, 0.0, 100000)
        self.assertAlmostEqual(mq0, 2000.0)
        self.assertAlmostEqual(hq0 / mq0, sk0)
        self.assertGreater(sk0, 1.0)
        self.assertLess(sk0, 1.2)

        cs, cus, tmin = arith.online_ddl_window(200_000_000, 20000.0, 3000.0, 15000.0)
        self.assertAlmostEqual(cs, 10000.0)
        self.assertAlmostEqual(cus, 2500.0)
        self.assertAlmostEqual(tmin, 12500.0 / 60.0)

    def test_group5_bloom_cache_miss_and_redis_cow(self):
        bpk, hk, mib, afp = arith.bloom_filter_stats(100_000_000, 0.01)
        self.assertAlmostEqual(bpk, 9.5850584, places=5)
        self.assertEqual(hk, 7)
        self.assertAlmostEqual(mib, 114.2628476, places=4)
        self.assertAlmostEqual(afp, 0.0100392, places=5)

        ndb, sdb, mult = arith.cache_origin_load(100000.0, 99.5, 95.0, 1.0)
        self.assertAlmostEqual(ndb, 500.0)
        self.assertAlmostEqual(sdb, 5000.0)
        self.assertAlmostEqual(mult, 10.0)

        _, sdb_jit, mult_jit = arith.cache_origin_load(100000.0, 99.5, 95.0, 10.0)
        self.assertAlmostEqual(sdb_jit, 950.0)
        self.assertAlmostEqual(mult_jit, 1.9)

        dpct4k, cow4k, rss4k = arith.redis_cow_overhead(32.0, 50000.0, 60.0, 4.0)
        self.assertAlmostEqual(dpct4k, 30.0666341, places=4)
        self.assertAlmostEqual(cow4k, 9.6213229, places=4)
        self.assertAlmostEqual(rss4k, 41.6213229, places=4)

        dpct2m, cow2m, _ = arith.redis_cow_overhead(32.0, 50000.0, 60.0, 2048.0)
        self.assertAlmostEqual(dpct2m, 100.0, places=5)
        self.assertAlmostEqual(cow2m, 32.0, places=5)

    def test_group6_kafka_and_elasticsearch(self):
        cwin, cs, cold = arith.kafka_catchup_pagecache(120.0, 200.0, 500.0, 64.0)
        self.assertAlmostEqual(cwin, 327.68)
        self.assertAlmostEqual(cs, 409.6)
        self.assertTrue(cold)

        _, _, warm = arith.kafka_catchup_pagecache(32.0, 200.0, 500.0, 64.0)
        self.assertFalse(warm)

        avg_g, spg, mhg, rec = arith.es_shard_bloat(1800.0, 3600, 64.0, 30.0, 4.0)
        self.assertAlmostEqual(avg_g, 0.5)
        self.assertAlmostEqual(spg, 56.25)
        self.assertAlmostEqual(mhg, 14.0625)
        self.assertEqual(rec, 60)

    def test_group7_ec_rebuild_and_hnsw_kv(self):
        ovh, rtb, gbps, nines = arith.ec_rebuild_stats(8, 4, 16.0, 4.0, 1.5)
        self.assertAlmostEqual(ovh, 1.5)
        self.assertAlmostEqual(rtb, 128.0)
        self.assertAlmostEqual(gbps, 71.1111111, places=4)
        self.assertGreater(nines, 18.0)

        vg, gg, tg, sq8, kve = arith.hnsw_kv_footprint(
            100_000_000, 768, 16, 4.0, 512.0, 32.0
        )
        self.assertAlmostEqual(vg, 286.1022949, places=5)
        self.assertAlmostEqual(gg, 11.9209290, places=5)
        self.assertAlmostEqual(tg, 298.0232239, places=5)
        self.assertAlmostEqual(sq8, 83.4465027, places=5)
        self.assertEqual(kve, 16384)

    def test_ebs_burst_depletion_and_run_26(self):
        base, burst, dmin, ref_h, drop = arith.ebs_burst_depletion(200.0, 2400.0)
        self.assertAlmostEqual(base, 600.0)
        self.assertAlmostEqual(burst, 3000.0)
        self.assertAlmostEqual(dmin, 50.0)
        self.assertAlmostEqual(ref_h, 2.5)
        self.assertAlmostEqual(drop, 4.0)

        base500, _, dmin500, ref500, drop500 = arith.ebs_burst_depletion(500.0, 2400.0)
        self.assertAlmostEqual(base500, 1500.0)
        self.assertAlmostEqual(dmin500, 100.0)
        self.assertAlmostEqual(ref500, 1.0)
        self.assertAlmostEqual(drop500, 1.6)

        _, _, dmin1000, _, drop1000 = arith.ebs_burst_depletion(1000.0, 2400.0)
        self.assertTrue(math.isinf(dmin1000))
        self.assertAlmostEqual(drop1000, 1.0)

        out = arith.run("run", ["26"])
        self.assertIn("MODEL 1:", out)
        self.assertIn("MODEL 4b:", out)

    def test_all_twenty_one_cli_subcommands_and_exit_codes(self):
        valid_calls = [
            ["btree", "100000000", "16", "200", "24", "0.7", "10000", "95"],
            ["lsm_waf", "4", "10", "1"],
            ["wal_sync", "2.0", "32", "512"],
            ["mvcc_bloat", "5000", "1800", "256", "50"],
            ["pool", "4000", "5", "32"],
            ["pitr", "2048", "512", "128", "64", "8"],
            ["bitrot", "48", "14"],
            ["quorum", "5", "3", "3", "99.9"],
            ["raft_lease", "1000", "500", "10", "200"],
            ["etcd_quota", "2000", "1024", "8", "1.25"],
            ["repl_lag", "8000", "2000", "10", "1000"],
            ["shard_hotspot", "64", "128000", "1.2", "100000"],
            ["ddl_copy", "200000000", "20000", "3000", "15000"],
            ["bloom", "100000000", "0.01"],
            ["cache_miss", "100000", "99.5", "95.0", "1"],
            ["redis_cow", "32", "50000", "60", "4"],
            ["kafka_lag", "120", "200", "500", "64"],
            ["es_shards", "1800", "3600", "64", "30", "4"],
            ["ec_rebuild", "8", "4", "16", "4", "1.5"],
            ["hnsw_mem", "100000000", "768", "16", "4", "512", "32"],
            ["ebs_burst", "200", "2400"],
        ]
        self.assertEqual(len(valid_calls), 21)
        buf = io.StringIO()
        with redirect_stdout(buf):
            for argv in valid_calls:
                self.assertEqual(arith.main(argv), 0, msg=f"failed for {argv}")
            self.assertEqual(arith.main(["--help"]), 0)
            self.assertEqual(arith.main([]), 2)
            self.assertEqual(arith.main(["nonexistent"]), 2)
            self.assertEqual(arith.main(["pool", "5000", "10", "32"]), 2)
            self.assertEqual(arith.main(["ddl_copy", "1000", "100", "500", "500"]), 2)


if __name__ == "__main__":
    unittest.main()
