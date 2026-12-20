"""Offline tests for time-independent CloudWatch log attribution."""
import unittest
from invocations import by_run


def line(stream, msg):
    return {"logStreamName": stream, "message": msg, "timestamp": 100}


class LogTest(unittest.TestCase):
    def test_interleaved_runs_and_delayed_stdout(self):
        entries = [line("x", "START RequestId: 1"), line("y", "START RequestId: 2"),
                   line("x", "REPORT RequestId: 1 Billed Duration: 5 ms"),
                   line("y", 'REPORT870 {"run": "b"}'),
                   line("x", 'REPORT870 {"run": "a"}'),
                   line("y", "REPORT RequestId: 2 Billed Duration: 8 ms"),
                   line("x", "START RequestId: 3"), line("x", 'REPORT870 {"run": "b"}'),
                   line("x", "REPORT RequestId: 3 Billed Duration: 10 ms")]
        groups = by_run(entries)
        self.assertEqual([len(groups[k]) for k in ("a", "b")], [3, 6])
        self.assertIn(entries[2], groups["a"])
        self.assertIn(entries[-1], groups["b"])

    def test_reject_incomplete_or_ambiguous_charges(self):
        start = line("x", "START RequestId: 1")
        chunk = line("x", 'REPORT870 {"run": "a"}')
        report = line("x", "REPORT RequestId: 1 Billed Duration: 5 ms")
        for rows in ([chunk, report], [start, chunk], [start, report],
                     [start, chunk, chunk, report],
                     [start, chunk, line("x", "REPORT RequestId: 2 Billed Duration: 5 ms")]):
            with self.assertRaises(ValueError):
                by_run(rows)


if __name__ == "__main__":
    unittest.main()
