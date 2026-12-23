"""Offline tests for paired SQL matching, billing units and audit invariants."""
import unittest
from decimal import Decimal as D
from audit_paired import estimate, same_query


def example(scanned=351757):
    return {"batch": {"scanned": scanned},
            "stream": {"input_wru": 2300, "probe_rru": 4,
                       "usage": {"reads": 100, "writes": 200, "calls": 10, "billed_ms": 4000}}}


class PairedTest(unittest.TestCase):
    def test_optional_terminal_semicolon(self):
        sql = "/* trial pair3 */ SELECT 'x;y' FROM orders;"
        self.assertTrue(same_query(sql[:-1], sql + "\n"))
        self.assertTrue(same_query(sql, sql))
        self.assertFalse(same_query(sql.replace("pair3", "pair4"), sql))
        self.assertFalse(same_query(sql.replace("x;y", "xy"), sql))

    def test_athena_minimum_and_rounding(self):
        for count, mb in ((1, 10), (351757, 10), (10 * 2**20, 10), (10 * 2**20 + 1, 11)):
            batch, _, _ = estimate(example(count))
            self.assertEqual(batch["athena"], D(5) * mb / 1024**2)
            self.assertEqual(batch["upload"] + batch["scheduler"], D("0.000006"))

    def test_billed_time_and_units(self):
        _, costs, probe = estimate(example())
        self.assertEqual(costs["compute"], D("0.0000166667"))
        self.assertEqual(costs["requests"], D("0.000002"))
        self.assertEqual(costs["orders"] + costs["metrics_writes"], D("0.0015625"))
        self.assertEqual(costs["metrics_reads"], D("0.0000125"))
        self.assertEqual(probe, D("0.0000005"))

    def test_probe_is_separate(self):
        more = example()
        more["stream"]["probe_rru"] = 999
        self.assertEqual(estimate(example())[:2], estimate(more)[:2])
        self.assertNotEqual(estimate(example())[2], estimate(more)[2])


if __name__ == "__main__":
    unittest.main()
