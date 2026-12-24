import unittest
from uuid import uuid4
from sync import apply, bootstrap, canonical, consume, diff, options, session


class Recovery(unittest.TestCase):
    def test_restart(self):
        with session() as (source, db):
            key = uuid4().hex
            source.insert_one({"_id": key, "n": 1})
            bootstrap(source, db)
            saved = options(db)
            source.update_one({"_id": key}, {"$set": {"n": 2}})
            with source.watch(**saved, full_document="updateLookup", max_await_time_ms=500) as stream:
                event = next(e for e in stream if e["operationType"] == "update")
                def crash():
                    raise RuntimeError("injected interruption")
                with self.assertRaises(RuntimeError):
                    apply(db, event, crash)
            self.assertEqual(options(db), saved)
            self.assertIn(canonical(key), diff(source, db)["changed"])
            consume(source, db)
            self.assertFalse(any(diff(source, db).values()))
            self.assertEqual(consume(source, db), 0)
            source.delete_one({"_id": key})
            self.assertIn(canonical(key), diff(source, db)["extra"])
            consume(source, db)
            self.assertFalse(any(diff(source, db).values()))

    def test_typed_ids(self):
        self.assertNotEqual(canonical("1"), canonical(1))
