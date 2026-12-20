"""Offline contract tests for the two ingestion paths. No AWS calls."""
import json
import unittest
from dataset import SIZES, MAX_RUNS, event_base, fixture, inputs, json_lines


class LoadTest(unittest.TestCase):
    def test_event_ranges_are_disjoint(self):
        occupied = set()
        for trial in (1797700000123, 1797700000124):
            for i in range(1, MAX_RUNS + 1):
                base = event_base(trial, i)
                keys = range(base, base + 23000)
                self.assertLess(keys[-1], 0)
                self.assertTrue(occupied.isdisjoint(keys))
                occupied.update(keys)
        self.assertEqual(len(occupied), 2 * MAX_RUNS * 23000)

    def test_same_logical_input(self):
        for size in SIZES:
            with self.subTest(orders=size):
                rows, groups = fixture(size)
                expected = {1000: [800, 200, 10405815, 2410],
                            10000: [8000, 2000, 100472208, 24086]}
                self.assertEqual(list(map(sum, zip(*groups.values()))), expected[size])
                raw = json_lines(rows).splitlines()
                records = list(inputs("test", "test-1", event_base(10000, 1), rows))
                self.assertEqual(len(raw), 23 * size // 10)
                self.assertEqual(len({r["order_id"] for r in records}), len(raw))
                self.assertEqual(len({(r["oid"],r["ver"]) for r in records}), 22 * size // 10)
                for line, d in zip(raw, records, strict=True):
                    s = json.loads(line)
                    self.assertEqual(
                        (s["order_id"],s["ver"],s["order_day"],s["category"],s["order_status"],s["cents"],s["items"]),
                        (d["oid"],d["ver"],d["day"],d["category"],d["status"],d["cents"],d["items"]))

    def test_invalid_configuration(self):
        with self.assertRaises(ValueError):
            fixture(0)
        for run in (0, MAX_RUNS+1):
            with self.assertRaises(ValueError):
                event_base(10000, run)


if __name__ == "__main__":
    unittest.main()
