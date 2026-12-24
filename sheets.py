"""Upsert batches to one worksheet. One writer must send batches in order."""

import secrets
import zlib
from urllib.parse import quote

from google.auth.transport.requests import AuthorizedSession
from google.oauth2.service_account import Credentials
from requests.exceptions import HTTPError

HEADERS = ["queueid", "username", "websitecode", "count", "server"]
_RECEIPT = "queue209.lastBatch.v1"
_SCOPE = "https://www.googleapis.com/auth/spreadsheets"


class SheetLayoutError(ValueError):
    """The selected tab cannot safely receive these rows."""


def _text(value):
    # Sheets returns numbers as doubles, but identifiers may have leading zeros
    # when stored as text. Preserve those exact strings.
    if isinstance(value, float) and value.is_integer():
        value = int(value)
    return str(value).strip()


def _key(row):
    if len(row) < 5:
        return None
    server = _text(row[4]).upper().removeprefix("SERVER").strip()
    queue, website = _text(row[0]), _text(row[2])
    if queue and website and server in {"1", "2", "3", "4", "5"}:
        return queue, website, int(server)
    return None


def _cells(key, row):
    queue, website, server = key
    # Typed stringValue keeps even names beginning with '=' literal.
    values = [{"stringValue": queue}, {"stringValue": str(row[1])}, {"stringValue": website},
              {"numberValue": int(row[3])}, {"numberValue": server}]
    return {"values": [{"userEnteredValue": v} for v in values]}


class Sheets:
    def __init__(self, sheet_id, worksheet_name, credentials_path):
        credentials = Credentials.from_service_account_file(str(credentials_path), scopes=[_SCOPE])
        self.session = AuthorizedSession(credentials)
        self.url = f"https://sheets.googleapis.com/v4/spreadsheets/{quote(sheet_id, safe='')}"
        self.name = worksheet_name
        self.tab_id = None
        self.index = None
        self.last = 0

    def _get(self, **params):
        response = self.session.get(self.url, params=params, timeout=30)
        response.raise_for_status()
        return response.json().get("sheets", [])

    def _write(self, requests):
        response = self.session.post(self.url + ":batchUpdate", json={"requests": requests}, timeout=30)
        response.raise_for_status()

    def _initialize(self, tab_id, create):
        grid = {"frozenRowCount": 1}
        props = {"sheetId": tab_id, "gridProperties": grid}
        if create:
            grid["columnCount"] = len(HEADERS)
            props["title"] = self.name
            requests = [{"addSheet": {"properties": props}}]
        else:
            requests = [{"updateSheetProperties": {
                "properties": props, "fields": "gridProperties.frozenRowCount",
            }}]
        style = {
            "backgroundColor": {"red": 0.06, "green": 0.25, "blue": 0.32},
            "textFormat": {"bold": True, "foregroundColor": {"red": 1, "green": 1, "blue": 1}},
        }
        header = [{"userEnteredValue": {"stringValue": key}, "userEnteredFormat": style}
                  for key in HEADERS]
        requests.append({"updateCells": {
            "start": {"sheetId": tab_id, "rowIndex": 0, "columnIndex": 0},
            "rows": [{"values": header}], "fields": "userEnteredValue,userEnteredFormat",
        }})
        for index, width in enumerate([235, 265, 135, 90, 115]):
            requests.append({"updateDimensionProperties": {
                "range": {"sheetId": tab_id, "dimension": "COLUMNS",
                          "startIndex": index, "endIndex": index + 1},
                "properties": {"pixelSize": width}, "fields": "pixelSize",
            }})
        self._write(requests)

    def _read(self, tab_id, targets=None):
        """Read A:E once at startup, then only the header, affected rows and tail."""
        base = {"sheetId": tab_id, "startColumnIndex": 0, "endColumnIndex": 5}
        ranges = [base]
        if targets is not None:
            ranges = [dict(base, startRowIndex=i, endRowIndex=i + 1)
                      for i in sorted({0, *targets}) if i < self.last]
            # The open-ended range includes any intervening appends.
            ranges.append(dict(base, startRowIndex=self.last))
        fields = ("sheets(properties(sheetId,title),data(startRow,rowData(values(userEnteredValue))),"
                  "developerMetadata(metadataId,metadataKey,metadataValue,visibility))")
        response = self.session.post(
            self.url + ":getByDataFilter", params={"fields": fields}, timeout=30,
            json={"dataFilters": [{"gridRange": region} for region in ranges]},
        )
        response.raise_for_status()
        tabs = response.json().get("sheets", [])
        tab = next((t for t in tabs if t["properties"]["sheetId"] == tab_id
                    and t["properties"]["title"] == self.name), None)
        if tab is None:
            raise SheetLayoutError("The destination tab changed. Verify the worksheet name.")
        markers = [m for m in tab.get("developerMetadata", [])
                   if m["metadataKey"] == _RECEIPT and m["visibility"] == "PROJECT"]
        if len(markers) > 1:
            raise SheetLayoutError("Multiple delivery markers found. Check for concurrent writers.")
        rows = {}
        for grid in tab.get("data", []):
            for number, row in enumerate(grid.get("rowData", []), grid.get("startRow", 0)):
                values = [next(iter(c.get("userEnteredValue", {}).values()), "")
                          for c in row.get("values", [])]
                if any(value != "" for value in values):
                    rows[number] = values
        if rows or markers or targets is not None:
            if [_text(v).lower() for v in rows.get(0, [])] != HEADERS:
                raise SheetLayoutError("Expected A1:E1 to contain " + ", ".join(HEADERS))
        return rows, markers[0] if markers else None

    def _reload(self, tab_id, initialize=False):
        rows, marker = self._read(tab_id)
        if not rows:
            if not initialize:
                raise SheetLayoutError("Header removed. Check the destination tab.")
            self._initialize(tab_id, create=False)
        # Leave any historical duplicates intact. Update the final matching row.
        self.index = {key: i for i, row in sorted(rows.items()) if i and (key := _key(row))}
        self.last = max(rows, default=0)
        return marker

    def _verify(self, keys):
        if self.index is None:
            return self._reload(self.tab_id)
        targets = {self.index[key]: key for key in keys if key in self.index}
        try:
            rows, marker = self._read(self.tab_id, targets)
        except HTTPError as error:
            if error.response is None or error.response.status_code != 400:
                raise
            # Deleted rows can put a cached row number outside the grid.
            return self._reload(self.tab_id)
        if max(rows) != self.last or any(_key(rows.get(i, [])) != key for i, key in targets.items()):
            return self._reload(self.tab_id)  # Rebuild after a sort, insertion or deletion.
        return marker

    def prepare(self):
        """Create the target if missing. Never rearrange an existing header."""
        self.tab_id = None
        tabs = self._get(fields="sheets(properties(sheetId,title))")
        ids = {tab["properties"]["title"]: tab["properties"]["sheetId"] for tab in tabs}
        if self.name in ids:
            tab_id = ids[self.name]
            self._reload(tab_id, initialize=True)
        else:
            # Specifying the ID allows creation and formatting in a single atomic call.
            tab_id = secrets.randbelow(2**31 - 1) + 1
            while tab_id in ids.values():
                tab_id = secrets.randbelow(2**31 - 1) + 1
            self._initialize(tab_id, create=True)
            self.index, self.last = {}, 0
        self.tab_id = tab_id

    def deliver(self, batch_id: str, rows: list[list]):
        """Retry with the same ID until acknowledged, then move to the next batch."""
        if not rows:
            return
        if not batch_id:
            raise ValueError("A persistent batch ID is required")
        latest = {}
        for row in rows:
            key = _key(row)
            if key is None:
                raise ValueError("Expected queueid, username, websitecode, count and server 1–5")
            latest[key] = _cells(key, row)
        if self.tab_id is None:
            self.prepare()
        previous = self._verify(latest)
        if previous and previous["metadataValue"] == batch_id:
            return

        # Use the same positive metadata ID on retries. Concurrent retries would
        # collide instead of appending twice. Only the previous receipt is removed.
        receipt = {
            "metadataId": 1 + zlib.crc32(batch_id.encode()) % (2**31 - 1),
            "metadataKey": _RECEIPT, "metadataValue": batch_id,
            "location": {"sheetId": self.tab_id}, "visibility": "PROJECT",
        }
        requests = []
        if previous:
            requests.append({"deleteDeveloperMetadata": {
                "dataFilter": {"developerMetadataLookup": previous},
            }})
        requests.append({"createDeveloperMetadata": {"developerMetadata": receipt}})
        new = {}
        for key, cells in latest.items():
            if key in self.index:
                requests.append({"updateCells": {
                    "start": {"sheetId": self.tab_id, "rowIndex": self.index[key], "columnIndex": 0},
                    "rows": [cells], "fields": "userEnteredValue",
                }})
            else:
                new[key] = cells
        if new:
            requests.append({"appendCells": {
                "sheetId": self.tab_id, "rows": list(new.values()), "fields": "userEnteredValue",
            }})
        try:
            self._write(requests)
        except Exception:
            self.index = None  # A lost response may mean an append already happened.
            raise
        for key in new:
            self.last += 1
            self.index[key] = self.last
