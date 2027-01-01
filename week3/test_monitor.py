import json
import unittest
from datetime import date
from unittest.mock import Mock
from alarm_audit import HERE, verify
from cost_day import fetch


class Monitor(unittest.TestCase):
    def setUp(self):
        self.data = json.loads((HERE/"alarm_run.json").read_text())

    def test_cycle(self):
        self.assertEqual(len(verify(self.data)), 3)

    def test_no_recovery(self):
        self.data["history"].pop()
        with self.assertRaises(AssertionError):
            verify(self.data)

    def test_missing_failure(self):
        self.data["Errors"][self.data["error_minute"]] = 0
        with self.assertRaises(AssertionError):
            verify(self.data)

    def test_actions_enabled(self):
        self.data["actions"] = True
        with self.assertRaises(AssertionError):
            verify(self.data)

    def test_bad_sequence(self):
        self.data["reports"].reverse()
        with self.assertRaises(AssertionError):
            verify(self.data)

    def test_extra_calls(self):
        self.data["Invocations"][self.data["error_minute"]] += 1
        with self.assertRaises(AssertionError):
            verify(self.data)


class Cost(unittest.TestCase):
    def test_empty_groups_are_not_a_zero_bill(self):
        ce = Mock()
        ce.list_cost_allocation_tags.return_value = {"CostAllocationTags": []}
        day = {"Start": "2026-12-27", "End": "2026-12-28"}
        row = {"TimePeriod": day, "Groups": [], "Estimated": True}
        ce.get_cost_and_usage.return_value = {"ResultsByTime": [row]}
        data = fetch(ce, date(2026, 12, 27))
        self.assertEqual(data["services"], {})
        self.assertTrue(data["estimated"])
        args = ce.get_cost_and_usage.call_args.kwargs
        self.assertEqual(args["Filter"]["Tags"]["Key"], "Project")
        self.assertEqual(args["TimePeriod"], day)
        self.assertEqual(args["GroupBy"][0]["Key"], "SERVICE")
