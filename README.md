# MongoDB Queue Monitor

![Shift timeline from 22:00 to 07:00 IST](docs/shift.svg)

A queue enters status `209` at 23:58. A second queue follows at 00:02. Both land in the Google Sheets tab dated for the evening the shift began.

### Reading the monitor

The monitor groups transitions by **server, queue ID and website code**. In the five-server demo, queue 1001 on server 1 produces separate rows for sites 1 and 2. Their counts are 15 and 4.

[Source listeners](sources.py) → [SQLite journal](journal.py) → [Sheet writer](sheets.py)

### Five-source demo

![One queue across five sources — synthetic demo output](docs/snapshot.svg)

[Read the demo output](docs/output.txt)

## Replay a shift offline

Use Python 3.11 or newer. From the repository root on Linux or macOS, run

```bash
python3 -m venv .venv
source .venv/bin/activate
python -m pip install -r requirements.txt
python monitor.py demo
```

For connected runs, copy [`.env.example`](.env.example) to `.env` and supply your own settings. Keep credentials and run data out of Git.

## From preview to reporting

| Command | Effect |
| --- | --- |
| `python -m unittest` | Test grouping, recovery and Sheets behavior offline |
| `python monitor.py preview` | Read the current state from configured sources |
| `python monitor.py watch` | Follow events in the terminal |
| `python monitor.py test-sheet` | Write to a dated test tab |
| `python monitor.py live` | Write to the live shift tab using all five sources |

Set read-only URIs in `.env`. Each slot defaults to `HotelRates_Live.Input`. Override with `SERVER1_MONGO_DATABASE` and `SERVER1_MONGO_COLLECTION` or the equivalent for another slot. For Sheets, enable the Sheets API, provide a local service account JSON file and share the destination spreadsheet with that account as an editor.

Polling can miss transitions between scans. Run `python monitor.py streams` to check stream support before switching `MODE` to `stream`. Keep `state/` on persistent storage for recovery. See [journal.py](journal.py) for shift boundaries and [sources.py](sources.py) for capture modes.
