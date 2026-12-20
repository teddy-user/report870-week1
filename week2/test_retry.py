"""Exercise the Lambda retry paths without credentials, network or real backoff."""
import json
import os
import unittest
from unittest.mock import Mock, patch

with patch.dict(os.environ, METRICS="test", EXPERIMENT="demo"), patch("boto3.client"):
    import processor as p


class Cancelled(Exception):
    def __init__(self, *codes):
        self.response = {"CancellationReasons": [{"Code": code} for code in codes]}


def snapshot(version=None):
    rows = [] if version is None else [
        p.encode(dict(pk="a#state", sk="1", ver=version, vector=[0, 1, 0, 0]))]
    return {"Responses": {"test": rows}, "ConsumedCapacity": [{"CapacityUnits": 1}]}


def record(v, status, strategy):
    row = dict(oid=1, ver=v, day="04", category="books", status=status,
               cents=1200, items=2, experiment="demo", run="a", strategy=strategy)
    return {"eventName": "INSERT", "dynamodb": {"NewImage": p.encode(row)}}


class RetryTest(unittest.TestCase):
    def setUp(self):
        self.db = Mock()
        self.db.exceptions.TransactionCanceledException = Cancelled
        self.db.batch_get_item.return_value = snapshot()
        for override in (patch.object(p, "db", self.db), patch.object(p.time, "sleep"),
                         patch.dict(os.environ, EXPERIMENT="demo")):
            override.start()
            self.addCleanup(override.stop)

    def invoke(self, strategy="reuse_tx"):
        with patch("builtins.print") as log:
            p.handler({"Records": [record(2, "PAID", strategy)]}, None)
        return json.loads(log.call_args.args[1])

    def test_identical_conflict_sequence(self):
        for mode, reads in (("baseline", 3), ("reuse_tx", 1)):
            with self.subTest(mode=mode):
                self.db.reset_mock()
                write = self.db.transact_write_items
                write.side_effect = [Cancelled("TransactionConflict", "None"),
                                     Cancelled("TransactionConflict"), {}]
                usage = self.invoke(mode)
                self.assertEqual(usage["conflicts"], 2)
                self.assertEqual(usage["batch_gets"], reads)
                self.assertEqual(usage["reused"], 3-reads)
                self.assertEqual(self.db.batch_get_item.call_count, reads)
                self.assertEqual(write.call_count, 3)
                self.assertEqual(write.call_args_list[0], write.call_args_list[-1])

    def test_newer_cancel_wins_between_attempts(self):
        self.db.batch_get_item.side_effect = [snapshot(), snapshot(3)]
        self.db.transact_write_items.side_effect = [
            Cancelled("TransactionConflict"), Cancelled("ConditionalCheckFailed")]
        usage = self.invoke()
        self.assertEqual((usage["reused"], usage["stale"], usage["batch_gets"]), (1, 1, 2))
        self.assertEqual(self.db.transact_write_items.call_count, 2)
        tx = self.db.transact_write_items.call_args.kwargs["TransactItems"]
        self.assertEqual(tx[0]["Put"]["ConditionExpression"], "attribute_not_exists(pk)")

    def test_mixed_cancellation_forces_read(self):
        self.db.transact_write_items.side_effect = [
            Cancelled("TransactionConflict", "ConditionalCheckFailed"), {}]
        self.assertEqual(self.invoke()["batch_gets"], 2)

    def test_invalid_and_exhausted_transactions_surface(self):
        write = self.db.transact_write_items
        for codes, attempts in [((), 1), (("ValidationError",), 1), (("TransactionConflict",), 15)]:
            write.reset_mock()
            write.side_effect = Cancelled(*codes)
            with self.assertRaises(Cancelled):
                self.invoke()
            self.assertEqual(write.call_count, attempts)

    def test_partial_read_never_writes(self):
        self.db.batch_get_item.return_value = dict(snapshot(), UnprocessedKeys={"test": {}})
        with self.assertRaises(RuntimeError):
            self.invoke()
        self.db.transact_write_items.assert_not_called()


if __name__ == "__main__":
    unittest.main()
