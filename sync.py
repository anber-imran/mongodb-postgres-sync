"""Single-writer MongoDB change stream consumer for a PostgreSQL read model."""
import argparse
import os
import json
from contextlib import contextmanager

import psycopg
from bson import BSON, json_util
from pymongo import MongoClient

UPSERT = """INSERT INTO lesson_mirror VALUES (%s, %s::jsonb)
            ON CONFLICT (key) DO UPDATE SET body = EXCLUDED.body"""


def canonical(value):
    return json_util.dumps(value, json_options=json_util.CANONICAL_JSON_OPTIONS,
                           sort_keys=True, allow_nan=False)


@contextmanager
def session():
    with MongoClient("mongodb://mongo:27017/?replicaSet=rs0") as client, psycopg.connect(
            os.environ["DATABASE_URL"], autocommit=True) as db:
        if not db.execute("SELECT pg_try_advisory_lock(203314)").fetchone()[0]:
            raise RuntimeError("A worker already owns this mirror")
        db.execute("CREATE TABLE IF NOT EXISTS lesson_mirror(key text PRIMARY KEY, body jsonb NOT NULL)")
        db.execute("CREATE TABLE IF NOT EXISTS cursor_state(singleton boolean PRIMARY KEY CHECK(singleton), options bytea NOT NULL)")
        yield client.learning.lessons, db


def checkpoint(db, options):
    db.execute("""INSERT INTO cursor_state VALUES (true,%s)
                  ON CONFLICT (singleton) DO UPDATE SET options=EXCLUDED.options""",
               (BSON.encode(options),))


def options(db):
    row = db.execute("SELECT options FROM cursor_state").fetchone()
    return BSON(bytes(row[0])).decode() if row else None


def bootstrap(source, db):
    # Replay from before the scan to cover writes concurrent with the copy.
    start = source.database.command("ping")["operationTime"]
    with db.transaction():
        db.execute("DELETE FROM lesson_mirror")
        for doc in source.find():
            db.execute(UPSERT, (canonical(doc["_id"]), canonical(doc)))
        checkpoint(db, {"start_at_operation_time": start})


def apply(db, event, before_commit=None):
    kind = event["operationType"]
    if kind not in ("insert", "update", "replace", "delete"):
        raise RuntimeError(f"Source changed ({kind}). Inspect it before rebuilding.")
    key = canonical(event["documentKey"]["_id"])
    doc = event.get("fullDocument")
    with db.transaction():
        if kind == "delete" or (kind == "update" and doc is None):
            db.execute("DELETE FROM lesson_mirror WHERE key=%s", (key,))
        else:
            db.execute(UPSERT, (key, canonical(doc)))
        checkpoint(db, {"resume_after": event["_id"]})
        if before_commit:
            before_commit()


def consume(source, db, follow=False):
    if options(db) is None:
        bootstrap(source, db)
    count = 0
    with source.watch(**options(db), full_document="updateLookup", max_await_time_ms=500) as stream:
        while stream.alive:
            event = stream.try_next()
            if event is None:
                if not follow:
                    return count
                continue
            apply(db, event)
            count += 1
            print(event["operationType"], count, flush=True)
    raise RuntimeError("Stream closed unexpectedly")


def diff(source, db):
    expected = {canonical(d["_id"]): canonical(d) for d in source.find()}
    actual = dict(db.execute("SELECT key, body::text FROM lesson_mirror"))
    return {"missing": sorted(expected.keys() - actual.keys()),
            "extra": sorted(actual.keys() - expected.keys()),
            "changed": sorted(k for k in actual.keys() & expected.keys()
                              if json.loads(actual[k]) != json.loads(expected[k]))}


def demo(source, db):
    source.replace_one({"_id": "sql"}, {"title": "SQL", "version": 1}, upsert=True)
    source.replace_one({"_id": "old"}, {"title": "Retired"}, upsert=True)
    consume(source, db)
    source.update_one({"_id": "sql"}, {"$inc": {"version": 1}})
    source.delete_one({"_id": "old"})
    source.replace_one({"_id": "index-demo"}, {"title": "Indexes"}, upsert=True)
    print("Before restart", diff(source, db))
    consume(source, db)
    result = diff(source, db)
    print("After restart", result)
    if any(result.values()):
        raise RuntimeError("Mirror differs")


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("mode", choices=["demo", "once", "follow", "check", "rebuild"])
    mode = parser.parse_args().mode
    with session() as (source, db):
        if mode == "demo":
            demo(source, db)
        elif mode == "check":
            result = diff(source, db)
            print(result)
            raise SystemExit(2 if any(result.values()) else 0)
        else:
            if mode == "rebuild":
                bootstrap(source, db)
            print("Applied", consume(source, db, mode == "follow"))
