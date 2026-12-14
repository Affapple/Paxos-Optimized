"""Run from src with python3 -m unittest -v test_recovery."""

import unittest
from unittest.mock import patch

import bench


class RecoveryTest(unittest.TestCase):
    def test_restarted_replica_replays_entire_chain(self):
        for mode in ("baseline", "optimized"):
            with self.subTest(mode=mode):
                scenario = bench.load_scenario("chain_internal_crash")
                expected = scenario.WORKLOAD["requests"] * scenario.WORKLOAD["clients"]
                # Keep the simulation available for inspection after bench.run.
                network = bench.Network(scenario.NETWORK, {
                    group: sorted(spec["nodes"]) for group, spec in scenario.GROUPS.items()
                })
                with patch.object(bench, "Network", return_value=network), \
                     patch.object(network, "restart", wraps=network.restart) as restart:
                    report = bench.run(scenario, mode)
                restart.assert_any_call("G1")
                self.assertTrue(report["finished"])
                self.assertEqual(report["requests"], expected)
                self.assertTrue({"G1", "G2"}.issubset(network.alive))
                g1, g2 = network.nodes["G1"], network.nodes["G2"]
                # Each client request invokes G once. A matching prefix is insufficient.
                self.assertEqual(len(g1.history), expected)
                self.assertEqual(g1.history, g2.history)
                self.assertEqual(g1.state, g2.state)
