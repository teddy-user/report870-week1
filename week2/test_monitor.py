"""Offline checks. No cloud credentials or network needed."""
import unittest
from unittest.mock import Mock
from monitor import alarm_spec, manage, metrics, reconcile
from datetime import datetime, timezone, timedelta


class MonitoringTest(unittest.TestCase):
    def setUp(self):
        self.cw = Mock()
        self.name = "unit"
        self.empty = {"MetricAlarms": []}
        self.alarm = alarm_spec(self.name)
        self.tags = self.alarm.pop("Tags")
        self.alarm.update(StateValue="OK", AlarmArn="example")
        self.found = {"MetricAlarms": [self.alarm]}
        self.data = dict(orders=1000, groups_match=True,
                         logs=dict(records=2300, calls=3, errors=0),
                         metrics=dict(Invocations=[{"Sum": 3}], Errors=[{"Sum": 0}],
                                      Throttles=[{"Sum": 0}],
                                      Duration=[dict(Sum=70, SampleCount=2, Maximum=45),
                                                dict(Sum=50, SampleCount=1, Maximum=50)]))

    def test_create_passive_alarm_only_once(self):
        self.cw.describe_alarms.side_effect = [self.empty, self.found]
        self.assertEqual(manage(self.cw, self.name, "create"), "created")
        with self.assertRaises(ValueError):
            manage(self.cw, self.name, "create")
        self.cw.put_metric_alarm.assert_called_once()
        config = self.cw.put_metric_alarm.call_args.kwargs
        self.assertEqual((config["Period"], config["Threshold"], config["EvaluationPeriods"]), (60, 1, 1))
        self.assertFalse(config["ActionsEnabled"])
        self.assertEqual(config["TreatMissingData"], "missing")
        self.assertNotIn("AlarmActions", config)

    def test_reject_other_owner_or_function(self):
        self.cw.describe_alarms.return_value = self.found
        self.cw.list_tags_for_resource.return_value = {"Tags": []}
        with self.assertRaises(ValueError):
            manage(self.cw, self.name, "remove")
        self.alarm["Dimensions"][0]["Value"] = "another"
        with self.assertRaises(ValueError):
            manage(self.cw, self.name, "remove")
        self.cw.delete_alarms.assert_not_called()

    def test_remove_scoped_alarm_and_verify_absence(self):
        self.cw.describe_alarms.side_effect = [self.found, self.empty, self.empty, self.empty]
        self.cw.list_tags_for_resource.return_value = {"Tags": self.tags}
        for _ in range(2):
            self.assertEqual(manage(self.cw, self.name, "remove"), "removed")
        self.cw.delete_alarms.assert_called_once_with(AlarmNames=["unit-errors"])

    def test_weighted_mean_and_count(self):
        result = reconcile(self.data)
        self.assertTrue(result["healthy"])
        self.assertEqual(result["mean_ms"], 40)
        self.assertEqual(result["max_ms"], 50)
        self.data["logs"]["calls"] = 4
        self.assertFalse(reconcile(self.data)["healthy"])

    def test_missing_is_not_zero(self):
        for metric in self.data["metrics"]:
            with self.subTest(metric=metric):
                points = self.data["metrics"][metric]
                self.data["metrics"][metric] = []
                self.assertFalse(reconcile(self.data)["healthy"])
                self.data["metrics"][metric] = points

    def test_errors_or_throttling_fail_validation(self):
        for metric in ("Errors", "Throttles"):
            self.data["metrics"][metric][0]["Sum"] = 1
            self.assertFalse(reconcile(self.data)["healthy"])
            self.data["metrics"][metric][0]["Sum"] = 0

    def test_sort_and_scope_to_single_function(self):
        t = datetime(2026, 12, 21, 19, tzinfo=timezone.utc)
        self.cw.get_metric_statistics.return_value = {
            "Datapoints": [dict(Timestamp=t+timedelta(minutes=k), Sum=0, Maximum=0, SampleCount=1)
                           for k in (1, 0)]}
        series = metrics(self.cw, self.name, t, t+timedelta(minutes=2))
        self.assertEqual(series["Errors"][0]["utc"], t.isoformat())
        for call in self.cw.get_metric_statistics.call_args_list:
            self.assertEqual(call.kwargs["Dimensions"], [{"Name": "FunctionName", "Value": self.name}])
            self.assertEqual(call.kwargs["Period"], 60)


if __name__ == "__main__":
    unittest.main()
