"""Offline regression tests with synthetic MongoDB changes only."""
import io
import os
from pathlib import Path
import tempfile
import threading
import unittest
from unittest.mock import Mock, patch

from pymongo.errors import OperationFailure

import monitor
import settings
from journal import Journal, doc_id
from settings import ConfigError, Server, servers
from sources import consume, decode, listen, snapshot, StreamInvalidated


S1 = Server("SERVER1", "mongodb://one")
S2 = Server("SERVER2", "mongodb://two")
TOKEN = {"_data": "abc"}
KEY = ("1001", "test.com", "1")


def event(i, status=209, op="update", website=1, username="test.com"):
    return {"documentKey": {"_id": i}, "operationType": op,
            "updateDescription": {"updatedFields": {"status": status}},
            "fullDocument": {"queueid": 1001, "websitecode": website, "username": username,
                             "status": status}}


class MonitorTests(unittest.TestCase):
    def setUp(self):
        clock = patch("journal.time.time", return_value=0)
        clock.start()
        self.addCleanup(clock.stop)
        folder = tempfile.TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        self.path = Path(folder.name) / "data.sqlite3"
        self.journal = Journal(self.path)
        self.addCleanup(lambda: self.journal.close())

    def take(self):
        ticket, rows = self.journal.batch(float("inf"))
        self.journal.acknowledge(ticket)
        return rows

    def feed(self, *events, server=S1):
        self.journal.changes(server, [decode(e) for e in events], TOKEN)

    def test_user_example_and_separate_site_server(self):
        self.feed(*(event(i) for i in range(15)), event(15, website=2))
        self.feed(event(0), server=S2)
        self.assertEqual(self.take(), [[*KEY, 15, 1], ["1001", "test.com", "2", 1, 1],
                                       [*KEY, 1, 2]])

    def test_outside_rules_count_only_new_entries(self):
        self.journal.snapshot(S1, {doc_id(1): KEY})
        self.feed(event(1, op="replace"), event(2, status=0), event(3, op="delete"))
        self.assertIsNone(self.journal.batch(float("inf")))
        self.feed(event(2, website=987654, username="outside-list"), event(2, op="replace"))
        self.assertEqual(self.take(), [["1001", "outside-list", "987654", 1, 1]])

    def test_fast_exit_and_reentry_replaces_count(self):
        self.feed(*(event(i) for i in range(15)))
        self.assertEqual(self.take(), [[*KEY, 15, 1]])
        self.feed(*(event(i, 0) for i in range(15)), *(event(i) for i in range(7)))
        self.assertEqual(self.take(), [[*KEY, 7, 1]])

    def test_late_lookup_and_unrelated_updates(self):
        change = event(4)
        change["fullDocument"]["status"] = 0
        self.feed(change)
        self.assertEqual(self.take(), [[*KEY, 1, 1]])
        change["updateDescription"] = {"updatedFields": {"cost": 20}}
        self.assertIsNone(decode(change))
        change["updateDescription"] = {"removedFields": ["status"]}
        self.feed(change, event(4, op="replace"))
        self.assertEqual(self.take(), [[*KEY, 1, 1]])

    def test_deletion_and_missing_fields(self):
        missing = event(3)
        missing["fullDocument"] = None
        with self.assertLogs("queue209", level="WARNING"):
            self.feed(missing)
        self.assertIsNone(self.journal.batch(float("inf")))
        self.feed(event(3, op="delete"), event(3, op="insert"))
        self.assertEqual(self.take(), [[*KEY, 1, 1]])

    def test_snapshot_unchanged_reentry_and_seed_overlap(self):
        baseline = {doc_id(1): KEY}
        self.journal.snapshot(S1, baseline)
        self.journal.snapshot(S1, baseline)
        self.assertIsNone(self.journal.batch(float("inf")))
        self.journal.snapshot(S1, {})
        self.journal.snapshot(S1, baseline)
        self.feed(event(1))
        self.assertEqual(self.take(), [[*KEY, 1, 1]])
        self.journal.snapshot(S2, baseline, TOKEN)
        self.feed(event(1), server=S2)
        self.assertEqual(self.take(), [[*KEY, 1, 2]])

    def test_inflight_immutable_and_recovered_with_checkpoint(self):
        self.feed(event(1), event(2))
        batch = self.journal.batch(float("inf"))
        self.feed(event(1, status=5), event(1))
        self.journal.close()
        self.journal = Journal(self.path)
        self.assertEqual(self.journal.checkpoint(S1), (True, TOKEN))
        self.assertEqual(self.journal.batch(), batch)
        self.assertEqual(self.take(), [[*KEY, 2, 1]])
        self.assertEqual(self.take(), [[*KEY, 1, 1]])
        self.assertIsNone(self.journal.batch(float("inf")))
        with self.assertRaises(ConfigError):
            self.journal.checkpoint(Server("SERVER1", "mongodb://another"))

    def test_burst_continues_across_batches_but_later_update_resets(self):
        with patch("journal.time.time", return_value=10):
            self.feed(event(0), event(1))
        self.assertIsNotNone(self.journal.batch(10.1))
        self.assertEqual(self.take(), [[*KEY, 2, 1]])
        with patch("journal.time.time", return_value=10.6):
            self.feed(event(2))
        self.assertEqual(self.take(), [[*KEY, 3, 1]])
        with patch("journal.time.time", return_value=20):
            self.feed(event(3))
        self.assertEqual(self.take(), [[*KEY, 1, 1]])

    def test_invalidation_saves_preceding_changes_and_clears_token(self):
        stream = Mock(resume_token=TOKEN, alive=True)
        stream.try_next.side_effect = [event(3), {"operationType": "invalidate"}]
        with self.assertRaises(StreamInvalidated), self.assertLogs("queue209", level="ERROR"):
            consume(stream, S1, self.journal, threading.Event())
        self.assertEqual(self.take(), [[*KEY, 1, 1]])
        self.assertEqual(self.journal.checkpoint(S1), (True, None))

    def test_auto_fallback_and_strict_stream(self):
        coll = Mock()
        coll.watch.side_effect = OperationFailure("standalone", code=40573)
        stop = threading.Event()
        with patch("sources.poll") as poll, self.assertLogs("queue209", level="WARNING"):
            listen(coll, S1, self.journal, stop, "auto", 2)
            poll.assert_called_once_with(coll, S1, self.journal, stop, 2)
        with self.assertRaises(OperationFailure):
            listen(coll, S1, self.journal, stop, "stream", 2)

    def test_snapshot_filter_only_numeric_status_and_no_partial_snapshots(self):
        coll = Mock()
        coll.find.return_value = [dict(event(i, status)["fullDocument"], _id=i)
                                  for i, status in enumerate([209, "209", [209], 0])]
        self.assertEqual(snapshot(coll), {doc_id(0): KEY})
        self.assertEqual(coll.find.call_args.args[0], {"status": 209})


class ConfigTests(unittest.TestCase):
    def test_all_five_required_for_live_and_no_duplicate_sources(self):
        cfg = {f"SERVER{n}_MONGO_URI": f"mongodb://fixture{n}" for n in range(1, 6)}
        self.assertEqual([s.number for s in servers(cfg, live=True)[0]], list(range(1, 6)))
        cfg.pop("SERVER4_MONGO_URI")
        self.assertEqual(servers(cfg)[1], ["SERVER4"])
        with self.assertRaises(ConfigError):
            servers(cfg, live=True)
        cfg["SERVER2_MONGO_URI"] = "mongodb://user:secret@fixture1:27017/"
        with self.assertRaises(ConfigError) as caught:
            servers(cfg)
        self.assertNotIn("secret", str(caught.exception))

    def test_configure_and_private_local_settings(self):
        with tempfile.TemporaryDirectory() as d, patch.object(settings, "ROOT", Path(d)):
            Path(d, ".env.example").write_text("GOOGLE_SHEET_ID=fake\n")
            with patch.dict(os.environ, {}, clear=True), patch("sys.stdout", io.StringIO()), \
                 patch("settings.getpass", side_effect=["mongodb://server1", "", "", "", ""]):
                settings.configure()
                cfg = settings.read_settings()
            self.assertEqual(cfg["SERVER1_MONGO_URI"], "mongodb://server1")
            self.assertEqual(Path(d, ".env").stat().st_mode & 0o777, 0o600)

    def test_tab_isolation_and_single_writer(self):
        with tempfile.TemporaryDirectory() as d, patch.object(monitor, "ROOT", Path(d)):
            cfg = {"GOOGLE_SHEET_ID": "fake", "GOOGLE_SERVICE_ACCOUNT_FILE": __file__}
            test = settings.sheet_settings(cfg, True)
            live = settings.sheet_settings(cfg, False)
            self.assertNotEqual(test[1], live[1])
            with monitor.state_for(test, 0.8), monitor.state_for(live, 0.8):
                with self.assertRaises(ConfigError), monitor.state_for(test, 0.8):
                    pass
            cfg["GOOGLE_WORKSHEET"] = test[1]
            with self.assertRaises(ConfigError):
                settings.sheet_settings(cfg, False)

    def test_default_demo_does_not_touch_services(self):
        with patch("monitor.read_settings") as read, patch("monitor.Sheets") as sheets, \
             patch("sys.argv", ["monitor.py"]), patch("sys.stdout", io.StringIO()) as output, \
             patch("sys.stderr", io.StringIO()):
            self.assertEqual(monitor.main(), 0)
            read.assert_not_called()
            sheets.assert_not_called()
            self.assertIn("queueid,username,websitecode,count,server", output.getvalue())
            self.assertIn("1001,test.com,1,15,1", output.getvalue())
            self.assertIn("1001,test.com,2,4,1", output.getvalue())


if __name__ == "__main__":
    unittest.main()
