from datetime import datetime, timezone
from unittest import TestCase
from unittest.mock import patch, Mock
from bson import Timestamp
from journal import Journal, event_date
from monitor import DailySheets
from sources import decode
from .test_monitor import S1, TOKEN, event


class DailyTests(TestCase):
    def test_poll_baseline_resets_each_shift_not_each_restart(self):
        j = Journal(":memory:")
        self.addCleanup(j.close)
        key = ("1001", "test.com", "1")
        with patch("journal.time.time", return_value=0):
            j.snapshot(S1, {})
            j.snapshot(S1, {b"a": key})
            ticket, rows = j.batch(float("inf"))
            self.assertEqual(rows[0][3], 1)
            j.acknowledge(ticket)
        with patch("journal.time.time", return_value=86400):
            j.snapshot(S1, {b"b": key})
            self.assertIsNone(j.batch(float("inf")))
            j.snapshot(S1, {b"b": key, b"c": key})
            self.assertEqual(j.batch(float("inf"))[1][0][3], 1)

    def test_midnight_is_one_shift(self):
        j = Journal(":memory:")
        self.addCleanup(j.close)
        changes = [decode(dict(event(i), wallTime=datetime.fromisoformat(stamp)))
                   for i, stamp in enumerate(["2026-12-20T18:29:59.900", "2026-12-20T18:30:00.010"])]
        j.changes(S1, changes, TOKEN)
        ticket, rows = j.batch(float("inf"))
        self.assertEqual(j.day_for(ticket), "2026-12-20")
        self.assertEqual(rows, [["1001", "test.com", "1", 2, 1]])
        j.acknowledge(ticket)
        self.assertIsNone(j.batch())

    def test_shift_edges_and_year_rollover(self):
        for utc, expected in [
            ("2026-12-31T16:29:59", None), ("2026-12-31T16:30:00", "2026-12-31"),
            ("2027-01-01T01:29:59", "2026-12-31"), ("2027-01-01T01:30:00", None),
            ("2027-01-01T16:30:00", "2027-01-01")]:
            second = datetime.fromisoformat(utc).replace(tzinfo=timezone.utc).timestamp()
            self.assertEqual(event_date(second), expected)

    def test_off_shift_still_advances_token(self):
        j = Journal(":memory:")
        self.addCleanup(j.close)
        j.changes(S1, [decode(dict(event(1), wallTime=datetime(2026,12,21,1,30)))], TOKEN)
        self.assertIsNone(j.batch(float("inf")))
        self.assertEqual(j.checkpoint(S1), (True, TOKEN))

    @patch("monitor.Sheets")
    @patch("monitor.event_date", side_effect=[None,"2026-12-20","2026-12-20",None])
    def test_no_extra_tabs_at_midnight_or_daytime(self, date, sheets):
        writer = DailySheets("fake", "209 Monitor", "file")
        for i in range(4):
            writer.prepare()
        sheets.assert_called_once_with("fake", "209 Monitor 2026-12-20", "file")

    def test_separate_shifts_and_late_retry(self):
        j = Journal(":memory:")
        self.addCleanup(j.close)
        changes = []
        for i, stamp in enumerate(["2026-12-21T01:29:59", "2026-12-21T16:30:00"]):
            changes.append(decode(dict(event(i), wallTime=datetime.fromisoformat(stamp))))
        j.changes(S1, changes, TOKEN)
        for day in ["2026-12-20", "2026-12-21"]:
            ticket, rows = j.batch(float("inf"))
            self.assertEqual(j.day_for(ticket), day)
            self.assertEqual(j.batch(), (ticket, rows))
            self.assertEqual(rows, [["1001", "test.com", "1", 1, 1]])
            j.acknowledge(ticket)
        self.assertIsNone(j.batch())

    def test_older_server_cluster_time(self):
        change = decode(dict(event(4), clusterTime=Timestamp(0, 1)))
        self.assertEqual(event_date(change.occurred), "1969-12-31")

    @patch("monitor.Sheets")
    @patch("monitor.event_date", side_effect=["2026-12-20", "2026-12-21"])
    def test_rotate_and_retry_yesterday(self, date, sheets):
        previous, today, retry = Mock(), Mock(), Mock()
        sheets.side_effect = [previous, today, retry]
        writer = DailySheets("fake", "209 Monitor TEST", "file")
        writer.prepare()
        writer.prepare()
        writer.deliver("2026-12-20", "ticket", [["1001", "test.com", "1", 15, 1]])
        self.assertEqual([c.args[1] for c in sheets.call_args_list],
                         ["209 Monitor TEST 2026-12-20", "209 Monitor TEST 2026-12-21",
                          "209 Monitor TEST 2026-12-20"])
        today.deliver.assert_not_called()
        retry.deliver.assert_called_once()

    def test_rapid_jenkins_reset_keeps_all_fifteen(self):
        j = Journal(":memory:")
        self.addCleanup(j.close)
        changes = []
        for i in range(15):
            update = dict(event(i), wallTime=datetime(2026,12,20,18))
            update["fullDocument"]["status"] = 3
            changes.append(decode(update))
        j.changes(S1, changes + [decode(event(i, 3)) for i in range(15)], TOKEN)
        self.assertEqual(j.batch(float("inf"))[1], [["1001", "test.com", "1", 15, 1]])
