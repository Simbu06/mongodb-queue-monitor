"""Offline tests of the Google Sheets request payloads and row cache."""
import unittest
from unittest.mock import Mock, patch

from requests.exceptions import Timeout

from sheets import HEADERS, SheetLayoutError, Sheets


ROW = ["00001234567890123456789", "=2+2", "9", 7, 4]
NAME = "Queue's test"


def response(*tabs):
    reply = Mock()
    reply.json.return_value = {"sheets": list(tabs)}
    return reply


def grid_row(row):
    return {"values": [{"userEnteredValue": {
        "stringValue" if isinstance(value, str) else "numberValue": value,
    }} for value in row[:5]]}


def plain(grid):
    return [next(iter(c["userEnteredValue"].values())) for c in grid["values"]]


class SheetsTests(unittest.TestCase):
    def setUp(self):
        self.rows = [HEADERS.copy()]
        self.receipt = None
        self.reads, self.writes = [], []
        self.props = {"sheetId": 0, "title": NAME}
        with patch("sheets.Credentials.from_service_account_file"), \
                patch("sheets.AuthorizedSession") as session:
            self.writer = Sheets("example", NAME, "fake.json")
            http = session.return_value
            self.assertFalse(http.mock_calls)
            http.get.return_value = response({"properties": self.props})
            http.post.side_effect = self.post

    def post(self, url, *, json, **options):
        if url.endswith(":getByDataFilter"):
            regions = [f["gridRange"] for f in json["dataFilters"]]
            self.reads.append(regions)
            data = []
            for region in regions:
                self.assertEqual(region["sheetId"], self.props["sheetId"])
                self.assertEqual(region["endColumnIndex"], 5)
                start = region.get("startRowIndex", 0)
                rows = self.rows[start:region.get("endRowIndex")]
                data.append({"startRow": start, "rowData": [grid_row(row) for row in rows]})
            return response({"properties": self.props, "data": data,
                             "developerMetadata": [self.receipt] if self.receipt else []})

        self.assertTrue(url.endswith(":batchUpdate"))
        self.writes.append(json["requests"])
        for op in json["requests"]:
            if "addSheet" in op:
                self.props = op["addSheet"]["properties"]
            if "deleteDeveloperMetadata" in op:
                lookup = op["deleteDeveloperMetadata"]["dataFilter"]["developerMetadataLookup"]
                self.assertEqual(lookup, self.receipt)
                self.receipt = None
            if "createDeveloperMetadata" in op:
                self.assertIsNone(self.receipt)
                marker = op["createDeveloperMetadata"]["developerMetadata"]
                self.assertEqual(marker["location"], {"sheetId": self.props["sheetId"]})
                self.receipt = {k: v for k, v in marker.items() if k != "location"}
            if "updateCells" in op:
                update = op["updateCells"]
                i = update["start"]["rowIndex"]
                self.assertEqual(update["start"], {"rowIndex": i, "columnIndex": 0,
                                                    "sheetId": self.props["sheetId"]})
                self.assertNotIn("note", update["fields"])
                self.rows[i][:5] = plain(update["rows"][0])
            if "appendCells" in op:
                append = op["appendCells"]
                self.assertEqual(append["sheetId"], self.props["sheetId"])
                self.rows.extend(map(plain, append["rows"]))
        return response()

    def test_create_and_style_only_missing_target(self):
        self.writer.session.get.return_value = response({"properties": {"sheetId": 17,
                                                                       "title": "Sheet1"}})
        self.writer.prepare()
        self.assertEqual(self.props["title"], NAME)
        self.assertNotEqual(self.props["sheetId"], 17)
        self.assertEqual(self.props["gridProperties"], {"frozenRowCount": 1, "columnCount": 5})
        self.assertEqual(self.rows[0], HEADERS)
        self.assertEqual(len(self.writes[0]), 7)

    def test_initialize_empty_existing_tab(self):
        self.rows = [[]]
        self.writer.prepare()
        self.assertEqual(self.writer.tab_id, 0)
        self.assertEqual(self.rows, [HEADERS])
        self.assertNotIn("addSheet", self.writes[0][0])

    def test_incompatible_headers_block_writes(self):
        self.rows[0] = HEADERS[:3] + ["server"]
        with self.assertRaises(SheetLayoutError):
            self.writer.prepare()
        self.rows[0] = HEADERS
        self.writer.prepare()
        self.rows[0] = HEADERS[::-1]
        with self.assertRaises(SheetLayoutError):
            self.writer.deliver("one", [ROW])
        self.assertFalse(self.writes)

    def test_last_row_wins_and_all_three_key_parts_matter(self):
        others = [["Q2", "me", "9", 1, 4], [ROW[0], "me", "10", 3, 4], [*ROW[:4], 5]]
        self.writer.deliver("one", [[ROW[0], "old", "9", 5, 4], ROW, *others])
        self.assertEqual(self.rows, [HEADERS, ROW, *others])
        cells = self.writes[-1][-1]["appendCells"]["rows"][0]["values"]
        self.assertEqual(cells[1]["userEnteredValue"], {"stringValue": "=2+2"})
        self.assertEqual(cells[3]["userEnteredValue"], {"numberValue": 7})
        self.assertEqual(cells[4]["userEnteredValue"], {"numberValue": 4})
        latest = [ROW[0], "new", "9", 1, 4]
        self.writer.deliver("two", [latest])
        self.assertEqual(self.rows, [HEADERS, latest, *others])
        self.assertEqual([r["startRowIndex"] for r in self.reads[-1]], [0, 1, 4])

    def test_legacy_server_and_numeric_keys(self):
        self.rows.append([123.0, "old", 9, 18, "SERVER1", "untouched"])
        latest = ["123", "new", "9", 2, 1]
        self.writer.deliver("one", [latest])
        self.assertEqual(self.rows, [HEADERS, [*latest, "untouched"]])

    def test_sort_after_initial_load(self):
        other = ["Q2", "me", "9", 1, 4]
        self.rows.extend([ROW.copy(), other])
        self.writer.prepare()
        self.rows[1:] = self.rows[1:][::-1]
        latest = [ROW[0], "new", "9", 3, 4]
        self.writer.deliver("one", [latest])
        self.assertEqual(self.rows, [HEADERS, other, latest])
        self.assertEqual(len(self.reads), 3)

    def test_retry_after_lost_ack_and_restart(self):
        self.writer.prepare()
        with patch.object(self.writer, "_write", side_effect=self.commit_then_timeout):
            with self.assertRaises(Timeout):
                self.writer.deliver("one", [ROW])
        self.writer.deliver("one", [ROW])
        self.writer.prepare()
        self.writer.deliver("one", [ROW])
        self.assertEqual(len(self.writes), 1)
        self.assertEqual(self.rows, [HEADERS, ROW])

    def commit_then_timeout(self, requests):
        self.post(":batchUpdate", json={"requests": requests})
        raise Timeout()

    def test_retry_after_failure_before_commit(self):
        self.writer.prepare()
        with patch.object(self.writer, "_write", side_effect=Timeout()) as failed:
            with self.assertRaises(Timeout):
                self.writer.deliver("one", [ROW])
        self.writer.deliver("one", [ROW])
        self.assertEqual(self.writes, [failed.call_args.args[0]])
        self.assertEqual(self.rows, [HEADERS, ROW])


if __name__ == "__main__":
    unittest.main()
