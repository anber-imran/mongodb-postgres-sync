# MongoDB to PostgreSQL Sync

[![Replication](https://github.com/anber-imran/mongodb-postgres-sync/actions/workflows/check.yml/badge.svg)](https://github.com/anber-imran/mongodb-postgres-sync/actions/workflows/check.yml)

A lesson changes while a reporting worker is offline. Another lesson disappears. How does the report catch up without copying the whole collection again?

This Python worker copies a MongoDB collection into a PostgreSQL JSONB table. It follows a change stream, saves its position alongside each write, and compares both databases to find missing, extra or outdated documents.

## Quick start

Install Docker with Compose v2. The stack runs its own single-node MongoDB replica set and PostgreSQL 16. No external database or credentials are required.

~~~sh
git clone https://github.com/anber-imran/mongodb-postgres-sync.git
cd mongodb-postgres-sync
docker compose build
docker compose run --rm sync demo
docker compose run --rm sync check
~~~

On a fresh stack, the first comparison finds a changed SQL lesson, an extra retired lesson and a missing index lesson. After restart all three lists should be empty. Running the demo again reuses its IDs.

## Try a change yourself

~~~sh
docker compose exec mongo mongosh learning --quiet --eval 'db.lessons.replaceOne({_id:42},{title:"Window functions"},{upsert:true})'
docker compose run --rm sync check
docker compose run --rm sync once
docker compose run --rm sync check
docker compose exec db psql -U postgres -c "SELECT key, body FROM lesson_mirror"
~~~

The first check returns exit code 2 if the mirror differs. The last check returns 0 after convergence. The shell example uses Bash or PowerShell.

| Mode | Behavior |
|---|---|
| once | Bootstrap if needed, resume until the first idle poll, then exit |
| follow | Stay connected and apply changes until stopped |
| check | Compare both collections while writes are quiet |
| rebuild | Replace the dedicated SQL mirror from the current source and catch up |
| demo | Write sample lessons, pause consumption, change the source and resume |

Run one command at a time. Stop follow before using check. Use **docker compose down** to stop the services while keeping their named volumes.

## Recovery design

~~~mermaid
flowchart LR
  A[MongoDB lessons] --> B[Change stream]
  B --> C[Python worker]
  C --> D[PostgreSQL transaction]
  D --> E[JSONB lesson mirror]
  D --> F[BSON resume token]
  F --> B
~~~

1. Capture the MongoDB operation time before the initial scan. Commit the copied rows and start position together. Replaying from that point covers writes made during the scan.
2. Apply inserts, replacements and updates by source ID. Deletes remove the destination row. MongoDB owns the data. A new source write wins over a manual SQL edit.
3. Commit the row and resume token in one transaction. A crash before commit leaves both unchanged. The next process can replay the event. A session advisory lock prevents overlapping consumers.
4. Compare canonical Extended JSON by typed ID. The integer 1 and string "1" remain distinct. Reconciliation detects drift, including edits made directly in PostgreSQL.

## Verify a crash

~~~sh
docker compose run --rm --entrypoint python sync -B -m unittest -v
~~~

[The integration test](test_sync.py) interrupts a transaction after the checkpoint write, verifies rollback, resumes the stream and checks deletion. It rebuilds the demo mirror, so run it only in this isolated stack. [GitHub Actions](.github/workflows/check.yml) runs the same sequence.

## Operational limits

This is an eventually consistent current-state mirror. Update lookups may see a later revision. Consumers can observe intermediate states as the worker catches up. Reconciliation loads both datasets in memory and can flag concurrent writes. Use a quiet window for a definitive comparison.

If the oplog no longer contains the checkpoint, inspect the source and use rebuild. Dropped or renamed collections require manual review. Only use documents representable in PostgreSQL JSONB. The local stack uses demo credentials and private container networking. It provides no production authentication or high availability.
