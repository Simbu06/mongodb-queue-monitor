#!/usr/bin/env python3
"""Watch all queues entering numeric status 209. No MongoDB writes or Jenkins calls."""
from datetime import datetime
import argparse
from collections import deque
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from contextlib import closing, contextmanager
import csv
import fcntl
import logging
import os
import signal
import sys
import threading

from journal import Journal, event_date
from settings import (ROOT, ConfigError, Server, configure, digest, read_settings, seconds,
                      servers, sheet_settings)
from sheets import HEADERS, SheetLayoutError, Sheets
from sources import probe, decode, error_summary, preview, run_server

log = logging.getLogger("queue209")


def print_rows(rows):
    csv.writer(sys.stdout, lineterminator="\n").writerows(rows)
    sys.stdout.flush()


def demo():
    print("Offline demonstration with synthetic records from five servers", file=sys.stderr)
    with closing(Journal(":memory:", group_seconds=0)) as journal:
        for n, count in enumerate([15, 8, 3, 10, 1], start=1):
            server = Server(f"SERVER{n}", f"mongodb://demo{n}")
            journal.snapshot(server, {})
            events = []
            for index in range(count + (4 if n == 1 else 0)):
                event = {"wallTime": datetime(2026, 12, 20, 18), "operationType": "update", "documentKey": {"_id": index},
                         "updateDescription": {"updatedFields": {"status": 209}},
                         "fullDocument": {"queueid": 1001, "username": "test.com",
                                          "websitecode": 1 if index < count else 2, "status": 209}}
                events.append(decode(event))
            journal.changes(server, events, {"demo": n})
        ticket, rows = journal.batch()
        print_rows([HEADERS, *rows])
        journal.acknowledge(ticket)
    return 0


def show_current(sources, streams=False):
    failed = False
    if not streams:
        print_rows([HEADERS])
    with ThreadPoolExecutor(max_workers=len(sources)) as pool:
        futures = {pool.submit(probe if streams else preview, s): s for s in sources}
        for task in as_completed(futures):
            server = futures[task]
            try:
                rows = task.result()
                if streams:
                    log.info("%s change streams OK", server.name)
                    continue
                print_rows(rows)
                log.info("%s current groups=%d documents=%d", server.name, len(rows),
                         sum(r[3] for r in rows))
            except Exception as error:
                log.error("%s check failed, %s", server.name, error_summary(error))
                failed = True
    return int(failed)


@contextmanager
def state_for(target, group_seconds):
    if target is None:
        with closing(Journal(":memory:", group_seconds)) as journal:
            yield journal
        return
    folder = ROOT / "state"
    folder.mkdir(mode=0o700, exist_ok=True)
    name = digest(*target[:2])[:20]
    with (folder / (name + ".lock")).open("a") as lock:
        try:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            raise ConfigError("Another monitor is already running for this tab.") from None
        with closing(Journal(folder / (name + ".sqlite3"), group_seconds)) as journal:
            yield journal


class DailySheets:
    """Open one tab per night shift and route delayed events by their original shift."""
    def __init__(self, sheet_id, prefix, credentials):
        self.sheet_id, self.prefix, self.credentials = sheet_id, prefix, credentials
        self.current = object()
        self.tabs = {}

    def tab(self, day):
        if day not in self.tabs:
            writer = Sheets(self.sheet_id, f"{self.prefix} {day}", self.credentials)
            writer.prepare()
            self.tabs[day] = writer
            log.info("Google Sheets ready for %s", writer.name)
        return self.tabs[day]

    def prepare(self):
        today = event_date()
        if today != self.current:
            if today is None:
                log.info("Outside the night shift. Waiting for 22:00 IST. Pending writes still retry.")
            else:
                self.tab(today)
            self.current = today
            for day in list(self.tabs):
                if day != today:
                    self.tabs.pop(day).session.close()

    def deliver(self, day, ticket, rows):
        self.tab(day).deliver(ticket, rows)
        if day != self.current:
            self.tabs.pop(day).session.close()


def send_pending(journal, writer, stop):
    delay = 2
    deliveries = deque()
    if writer is None:
        print_rows([HEADERS])
    while not stop.is_set():
        try:
            if writer is not None:
                writer.prepare()
            batch = journal.batch()
            if not batch:
                stop.wait(0.025)
                continue
            ticket, rows = batch
            if writer is None:
                print_rows(rows)
            else:
                # Allow immediate bursts, reserving API capacity for tab setup and retries.
                now = time.monotonic()
                while deliveries and deliveries[0] <= now - 60:
                    deliveries.popleft()
                if len(deliveries) >= 48:
                    stop.wait(max(0, deliveries[0] + 60 - now))
                    continue
                deliveries.append(now)
                writer.deliver(journal.day_for(ticket), ticket, rows)
                log.info("Delivered %d rows, %d documents", len(rows), sum(r[3] for r in rows))
            journal.acknowledge(ticket)
            delay = 2
        except SheetLayoutError:
            raise
        except Exception as error:
            if writer is None:
                raise
            log.error("Delivery failed, %s. Pending rows retained. Retrying in %ds.",
                      error_summary(error), delay)
            stop.wait(delay)
            delay = min(60, 2 * delay)


def monitor(sources, cfg, target):
    interval = seconds(cfg, "POLL_SECONDS", 2, 0.25, 3600)
    grouping = seconds(cfg, "GROUP_SECONDS", 0.8, 0, 5)
    modes = {}
    for server in sources:
        mode = (cfg.get(server.name + "_MODE") or cfg.get("MODE") or "stream").lower()
        if mode not in {"stream", "poll", "auto"}:
            raise ConfigError(f"Invalid mode for {server.name}. Use auto, stream or poll.")
        modes[server.name] = mode
    writer = DailySheets(*target) if target else None
    log.info("Destination %s", target[1] if target else "terminal only")
    stop = threading.Event()
    for signum in (signal.SIGINT, signal.SIGTERM):
        signal.signal(signum, lambda *_: stop.set())
    with state_for(target, grouping) as journal:
        for s in sources:
            journal.checkpoint(s)
        with ThreadPoolExecutor(max_workers=len(sources)) as pool:
            for s in sources:
                pool.submit(run_server, s, journal, stop, modes[s.name], interval)
            try:
                send_pending(journal, writer, stop)
            finally:
                stop.set()
        if not writer:
            while batch := journal.batch(float("inf")):
                print_rows(batch[1])
                journal.acknowledge(batch[0])
    log.info("Monitor stopped")
    return 0


def main():
    os.umask(0o077)
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    logging.getLogger("pymongo").setLevel(logging.CRITICAL)
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("command", nargs="?", default="demo",
                        choices=["demo", "configure", "check", "streams", "preview", "watch",
                                 "test-sheet", "live"],
                        help="Default demo is offline. Only test-sheet and live write to Google.")
    command = parser.parse_args().command
    if command == "demo":
        return demo()
    if command == "configure":
        configure()
        return 0
    cfg = read_settings()
    sources, missing = servers(cfg, live=command == "live")
    if missing:
        log.warning("Missing %s. Running with %d configured sources only.",
                    ", ".join(missing), len(sources))
    if command == "check":
        for server in sources:
            print(f"{server.name}  {server.database}.{server.collection}  URI configured")
        try:
            target = sheet_settings(cfg, False)
            Sheets(*target)
        except ConfigError:
            raise
        except Exception as error:
            raise ConfigError(f"Check the Google service account file ({error_summary(error)}).") from None
        print(f"Google credentials loaded locally. Live tab = {target[1]}. No network check.")
        return int(bool(missing))
    if command in {"preview", "streams"}:
        return show_current(sources, command == "streams")
    target = None if command == "watch" else sheet_settings(cfg, command == "test-sheet")
    return monitor(sources, cfg, target)


if __name__ == "__main__":
    try:
        sys.exit(main())
    except (ConfigError, SheetLayoutError) as error:
        log.error("%s", error)
        sys.exit(2)
    except KeyboardInterrupt:
        sys.exit(130)
    except Exception as error:
        log.error("Cannot run monitor (%s). Check .env and local file permissions.", error_summary(error))
        sys.exit(1)
