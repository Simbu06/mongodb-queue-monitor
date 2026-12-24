"""MongoDB reads only. One independent listener and checkpoint per source."""
from collections import Counter
from datetime import timezone
import logging
import time

from pymongo import MongoClient
from pymongo.errors import OperationFailure

from journal import Change, doc_id, queue_key

log = logging.getLogger("queue209")
FIELDS = {"status": 1, "queueid": 1, "username": 1, "websitecode": 1, "_id": 1}
PIPELINE = [
    {"$match": {"$or": [
        {"operationType": "insert", "fullDocument.status": 209},
        {"operationType": {"$in": ["replace", "delete", "invalidate", "drop", "rename"]}},
        {"operationType": "update", "updateDescription.updatedFields.status": {"$exists": True}},
        {"operationType": "update", "updateDescription.removedFields": "status"},
    ]}},
    {"$project": {
        "_id": 1, "operationType": 1, "documentKey._id": 1, "wallTime": 1, "clusterTime": 1,
        "updateDescription.updatedFields.status": 1, "updateDescription.removedFields": 1,
        "updateDescription.updatedFields.queueid": 1, "updateDescription.updatedFields.username": 1,
        "updateDescription.updatedFields.websitecode": 1,
        "fullDocument.status": 1, "fullDocument.queueid": 1,
        "fullDocument.username": 1, "fullDocument.websitecode": 1,
    }},
]


def client_for(server):
    return MongoClient(server.uri, appname="queue209-reader", serverSelectionTimeoutMS=10000,
                       connectTimeoutMS=10000, socketTimeoutMS=30000)


def snapshot(collection):
    cursor = collection.find({"status": 209}, FIELDS, batch_size=1000)
    return {doc_id(row["_id"]): queue_key(row) for row in cursor if row.get("status") == 209}


def probe(server):
    with client_for(server) as client:
        coll = client[server.database][server.collection]
        with open_stream(coll, None):
            pass
        coll.find_one({"status": 209}, {"_id": 1}, max_time_ms=10000)


def preview(server):
    with client_for(server) as client:
        coll = client[server.database][server.collection]
        counts, usernames = Counter(), {}
        skipped = 0
        for key in snapshot(coll).values():
            if not key:
                skipped += 1
                continue
            queueid, username, site = key
            counts[queueid, site] += 1
            usernames[queueid, site] = username
        if skipped:
            log.warning("%s skipped %d documents with missing fields", server.name, skipped)
        return [[q, usernames[q, site], site, n, server.number]
                for (q, site), n in sorted(counts.items())]


def decode(event):
    op = event["operationType"]
    if op in {"drop", "rename", "invalidate"}:
        raise StreamInvalidated
    document = event.get("fullDocument") or {}
    if op == "update":
        # updateLookup can return a later version. Trust the event for status.
        changes = event["updateDescription"]
        updated = changes.get("updatedFields", {})
        if "status" not in updated and "status" not in changes.get("removedFields", []):
            return None
        entered = updated.get("status") == 209
        document = {**document, **updated}
    elif op in {"insert", "replace"}:
        entered = document.get("status") == 209
    elif op == "delete":
        entered = False
    else:
        return None
    occurred = event.get("wallTime")
    if occurred is not None:
        occurred = occurred.replace(tzinfo=timezone.utc).timestamp()
    elif event.get("clusterTime") is not None:
        occurred = event["clusterTime"].time
    return Change(doc_id(event["documentKey"]["_id"]), entered,
                  queue_key(document) if entered else None, op in {"insert", "update"}, occurred)


HISTORY_LOST = {136, 260, 280, 286}


class StreamInvalidated(Exception):
    pass


def open_stream(collection, token):
    options = {"resume_after": token} if token else {}
    return collection.watch(PIPELINE, full_document="updateLookup",
                            max_await_time_ms=50, batch_size=500, **options)


def consume(stream, server, journal, stop):
    events = []
    saved = stream.resume_token
    last_commit = time.monotonic()
    try:
        while not stop.is_set():
            event = stream.try_next()
            if event is not None:
                change = decode(event)
                if change is not None:
                    events.append(change)
            if not stream.alive:
                raise StreamInvalidated
            now = time.monotonic()
            # Flush bursts together. Never advance the token past unsaved events.
            if (events and (len(events) >= 500 or now - last_commit >= 0.05 or event is None)
                    or (stream.resume_token != saved and now - last_commit >= 10)):
                saved = stream.resume_token
                journal.changes(server, events, saved)
                events.clear()
                last_commit = now
    except (StreamInvalidated, OperationFailure) as error:
        if isinstance(error, OperationFailure) and error.code not in HISTORY_LOST:
            raise
        journal.changes(server, events, None)
        log.error("%s change history interrupted. Will rescan. Brief changes may be missing.",
                  server.name)
        raise
    if events:
        journal.changes(server, events, stream.resume_token)


def poll(collection, server, journal, stop, interval):
    log.warning("%s polling every %gs. Brief transitions between scans can be missed.",
                server.name, interval)
    first = True
    while not stop.is_set():
        rows = snapshot(collection)
        journal.snapshot(server, rows)
        if first:
            log.info("%s polling ready (%d current documents)", server.name, len(rows))
            first = False
        stop.wait(interval)


def listen(collection, server, journal, stop, mode, interval):
    if mode == "poll":
        return poll(collection, server, journal, stop, interval)
    _, token = journal.checkpoint(server)
    try:
        stream = open_stream(collection, token)
    except OperationFailure as error:
        if mode == "auto" and error.code in {13, 40573}:
            log.warning("%s change stream unavailable (code %s)", server.name, error.code)
            return poll(collection, server, journal, stop, interval)
        if not token or error.code not in HISTORY_LOST:
            raise
        log.error("%s lost change history. Reconciling current 209 records. "
                  "Short-lived changes in the gap may be missing.", server.name)
        token = None
        stream = open_stream(collection, None)

    with stream:
        if token is None:
            # Open before the baseline query to retain changes during the scan.
            journal.snapshot(server, snapshot(collection), stream.resume_token)
        log.info("%s change stream ready (%s)", server.name, "resumed" if token else "new")
        consume(stream, server, journal, stop)


def error_summary(error):
    # Never log connection strings, usernames, database documents or access tokens.
    code = getattr(error, "code", None) or getattr(getattr(error, "response", None), "status_code", None)
    return type(error).__name__ + (f" (code {code})" if code else "")


def run_server(server, journal, stop, mode, interval):
    delay = 1
    while not stop.is_set():
        started = time.monotonic()
        try:
            with client_for(server) as client:
                coll = client[server.database][server.collection]
                listen(coll, server, journal, stop, mode, interval)
        except Exception as error:
            if time.monotonic() - started > 60:
                delay = 1
            log.error("%s %s. Retrying in %ds.", server.name, error_summary(error), delay)
            stop.wait(delay)
            delay = min(30, delay * 2)
