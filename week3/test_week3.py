import json
import unittest
from audit import verify, reference, HERE
from control import scope


class Validation(unittest.TestCase):
    def setUp(self):
        self.data = json.loads((HERE/"pairs.json").read_text())
        self.pairs = self.data["pairs"]

    def test_two_each(self):
        checked = verify(self.data)
        self.assertEqual([v["orders"] for v in checked], [1000,10000]*2)
        self.assertEqual(len({i["batch_usd"] for i in checked}), 1)

    def test_group_swap_preserving_total(self):
        groups = self.pairs[1]["batch"]["groups"]
        a, b = sorted(groups)[:2]
        groups[a][2] -= 1
        groups[b][2] += 1
        with self.assertRaises(AssertionError):
            verify(self.data)

    def test_wrong_input_size(self):
        self.pairs[0]["batch"]["scanned"] = reference(10000)[1]
        with self.assertRaises(AssertionError):
            verify(self.data)

    def test_different_time_origin(self):
        self.pairs[2]["wait_ms"] += 50
        with self.assertRaises(AssertionError):
            verify(self.data)

    def test_invalid_latency(self):
        self.pairs[0]["stream"]["observed_ms"] = 0
        with self.assertRaises(AssertionError):
            verify(self.data)

    def test_missing_logs(self):
        self.pairs[3]["stream"]["usage"]["records"] -= 1
        with self.assertRaises(AssertionError):
            verify(self.data)

    def test_repeat_missing(self):
        self.pairs.pop()
        with self.assertRaises(AssertionError):
            verify(self.data)

    def test_no_error_pollution(self):
        self.pairs[-1]["stream"]["usage"]["errors"] = 1
        with self.assertRaises(AssertionError):
            verify(self.data)


class Guardrails(unittest.TestCase):
    def test_alarm(self):
        template = json.loads((HERE/"alarm.json").read_text())
        alarm, = template["Resources"].values()
        self.assertEqual(alarm["Type"], "AWS::CloudWatch::Alarm")
        a = alarm["Properties"]
        self.assertFalse(a["ActionsEnabled"])
        self.assertTrue(all(k not in a for k in ["AlarmActions", "OKActions", "InsufficientDataActions"]))
        self.assertEqual((a["Namespace"], a["MetricName"], a["Period"], a["Threshold"]),
                         ("AWS/Lambda", "Errors", 60, 1))
        self.assertEqual(a["Dimensions"], [{"Name":"FunctionName", "Value":{"Ref":"FunctionName"}}])

    def test_scope(self):
        state = {"start":1234567890123, "function":True, "name":"report870-w3-1234567890"}
        self.assertEqual(scope(state), state["name"])
        for changed in [dict(name="arbitrary"),dict(cleaned=True),dict(function=False)]:
            with self.assertRaises(ValueError):
                scope(dict(state, **changed))

    def test_deployed_controls(self):
        c = json.loads((HERE/"review.json").read_text())["controls"]
        self.assertEqual((c["region"], c["mapping"]), ("us-east-1", "Enabled"))
        for key in ["tags", "lab_role", "source_matches", "target_matches", "only_trial", "scheduler_trust"]:
            self.assertIs(c[key], True)
        self.assertEqual(c["s3_encryption"], "AES256")
        self.assertEqual(len(c["s3_block"]), 4)
        self.assertTrue(all(c["s3_block"].values()))

    def test_alarm_before_pairs(self):
        from datetime import datetime
        transition, = json.loads((HERE/"baseline.json").read_text())
        self.assertEqual((transition["before"], transition["after"]), ("INSUFFICIENT_DATA", "OK"))
        first = json.loads((HERE/"pairs.json").read_text())["pairs"][0]
        self.assertLess(datetime.fromisoformat(transition["utc"]), datetime.fromisoformat(first["begin"]))
