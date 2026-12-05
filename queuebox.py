"""QueueBox: durable local jobs on one machine. Standard library only."""

import argparse
from contextlib import contextmanager
import hashlib
import json
import os
import sqlite3
import time
from uuid import uuid4

KINDS = ("sha256", "word-count")
STATES = ("queued", "running", "succeeded", "dead")
SCHEMA = """
CREATE TABLE IF NOT EXISTS jobs (
    id TEXT PRIMARY KEY,
    kind TEXT NOT NULL,
    payload TEXT NOT NULL,
    state TEXT NOT NULL CHECK(state IN ('queued','running','succeeded','dead')),
    attempts INTEGER NOT NULL DEFAULT 0,
    max_attempts INTEGER NOT NULL,
    available_at REAL NOT NULL,
    token TEXT,
    lease_until REAL,
    result TEXT,
    error TEXT,
    created_at REAL NOT NULL,
    updated_at REAL NOT NULL,
    CHECK ((state = 'running' AND token IS NOT NULL AND lease_until IS NOT NULL)
        OR (state <> 'running' AND token IS NULL AND lease_until IS NULL))
);
CREATE INDEX IF NOT EXISTS jobs_ready ON jobs(state, available_at, created_at, id);
CREATE INDEX IF NOT EXISTS jobs_leases ON jobs(state, lease_until);
"""


class Queue:
    def __init__(self, path, clock=time.time):
        self.db = sqlite3.connect(path, isolation_level=None, timeout=5)
        self.db.row_factory = sqlite3.Row
        self.db.execute("PRAGMA journal_mode=WAL")
        self.db.execute("PRAGMA synchronous=FULL")
        self.db.executescript(SCHEMA)
        self.clock = clock

    @contextmanager
    def write(self):
        self.db.execute("BEGIN IMMEDIATE")
        try:
            yield
            self.db.commit()
        except BaseException:
            self.db.rollback()
            raise

    def close(self):
        self.db.close()

    def enqueue(self, kind, payload, max_attempts=3):
        if kind not in KINDS:
            raise ValueError("Unknown job kind")
        if not isinstance(payload, str) or len(payload.encode("utf-8")) > 65536:
            raise ValueError("Payload must be text of at most 64 KiB")
        if type(max_attempts) is not int or not 1 <= max_attempts <= 12:
            raise ValueError("max_attempts must be 1–12")
        ident, now = uuid4().hex, self.clock()
        self.db.execute(
            """INSERT INTO jobs(id,kind,payload,state,max_attempts,available_at,created_at,updated_at)
               VALUES (?,?,?,'queued',?,?,?,?)""", (ident, kind, payload, max_attempts, now, now, now)
        )
        return ident

    def claim(self, lease=30):
        if not 1 <= lease <= 300:
            raise ValueError("lease must be 1–300 seconds")
        with self.write():
            now = self.clock()
            expired = self.db.execute(
                "SELECT * FROM jobs WHERE state='running' AND lease_until<=?", (now,)
            ).fetchall()
            for row in expired:
                self._fail(row, "lease expired", now)
            row = self.db.execute(
                """SELECT * FROM jobs WHERE state='queued' AND available_at<=?
                   ORDER BY available_at,created_at,id LIMIT 1""", (now,)
            ).fetchone()
            if row is None:
                return None
            token = uuid4().hex
            self.db.execute(
                """UPDATE jobs SET state='running',attempts=attempts+1,
                   token=?,lease_until=?,updated_at=? WHERE id=?""", (token, now + lease, now, row["id"])
            )
            return dict(self.db.execute("SELECT * FROM jobs WHERE id=?", (row["id"],)).fetchone())

    def _fail(self, row, reason, now):
        dead = row["attempts"] >= row["max_attempts"]
        delay = 0 if dead else min(60, 2 ** (row["attempts"] - 1))
        self.db.execute(
            """UPDATE jobs SET state=?,token=NULL,lease_until=NULL,available_at=?,
               error=?,updated_at=? WHERE id=?""",
            ("dead" if dead else "queued", now + delay, str(reason)[:240], now, row["id"])
        )

    def fail(self, ident, token, reason):
        with self.write():
            now = self.clock()
            row = self.db.execute(
                """SELECT * FROM jobs WHERE id=? AND token=? AND state='running'
                   AND lease_until>?""", (ident, token, now)
            ).fetchone()
            if row is None:
                return False
            self._fail(row, reason, now)
            return True

    def finish(self, ident, token, result):
        with self.write():
            now = self.clock()
            cursor = self.db.execute(
                """UPDATE jobs SET state='succeeded',token=NULL,lease_until=NULL,result=?,
                   error=NULL,updated_at=? WHERE id=? AND token=? AND state='running' AND lease_until>?""",
                (json.dumps(result), now, ident, token, now)
            )
            return cursor.rowcount == 1

    def status(self, limit=15):
        if type(limit) is not int or not 1 <= limit <= 100:
            raise ValueError("limit must be 1–100")
        now = self.clock()
        self.db.execute("BEGIN")
        try:
            counts = dict.fromkeys(STATES, 0)
            counts.update(self.db.execute("SELECT state,COUNT(*) FROM jobs GROUP BY state"))
            expired = self.db.execute(
                "SELECT COUNT(*) FROM jobs WHERE state='running' AND lease_until<=?", (now,)
            ).fetchone()[0]
            recent = [dict(r) for r in self.db.execute(
                """SELECT id,kind,state,attempts,max_attempts,error,result
                   FROM jobs ORDER BY updated_at DESC,id DESC LIMIT ?""", (limit,)
            )]
            for job in recent:
                if job["result"] is not None:
                    job["result"] = json.loads(job["result"])
            return {"counts": counts, "expired_leases": expired, "recent": recent}
        finally:
            self.db.rollback()


def run_job(kind, payload):
    if kind == "sha256":
        return {"digest": hashlib.sha256(payload.encode("utf-8")).hexdigest()}
    if kind == "word-count":
        return {"words": len(payload.split())}
    raise ValueError("Unsupported handler")


def work_one(queue, lease=30):
    job = queue.claim(lease)
    if job is None:
        return None
    try:
        result = run_job(job["kind"], job["payload"])
    except Exception as exc:
        return {"id": job["id"], "event": "failed" if queue.fail(
            job["id"], job["token"], type(exc).__name__
        ) else "stale"}
    return {"id": job["id"], "event": "succeeded" if queue.finish(
        job["id"], job["token"], result
    ) else "stale"}


def main():
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("--db", default=os.environ.get("QUEUEBOX_DB", "queuebox.db"))
    commands = cli.add_subparsers(required=True, dest="action")
    enqueue = commands.add_parser("enqueue")
    enqueue.add_argument("kind", choices=KINDS)
    enqueue.add_argument("text")
    enqueue.add_argument("--max-attempts", default=3, type=int)
    worker = commands.add_parser("worker")
    worker.add_argument("--once", action="store_true")
    worker.add_argument("--lease", default=30, type=int)
    status = commands.add_parser("status")
    status.add_argument("--limit", default=15, type=int)
    args = cli.parse_args()
    try:
        queue = Queue(args.db)
        try:
            if args.action == "enqueue":
                print(queue.enqueue(args.kind, args.text, args.max_attempts))
            elif args.action == "status":
                print(json.dumps(queue.status(args.limit), indent=2))
            else:
                while True:
                    event = work_one(queue, args.lease)
                    if event:
                        print(json.dumps(event), flush=True)
                    if args.once:
                        break
                    if not event:
                        time.sleep(0.25)
        finally:
            queue.close()
    except KeyboardInterrupt:
        pass
    except (ValueError, sqlite3.Error) as exc:
        cli.exit(2, f"queuebox: {exc}\n")


if __name__ == "__main__":
    main()
