import hashlib
import logging
import sys
import time
from pathlib import Path
from typing import Optional

import psycopg
from psycopg import sql
from psycopg.errors import DeadlockDetected, LockNotAvailable

log = logging.getLogger("db_migration")
LOCK_POLL_SECONDS = 1


class MigrationError(Exception):
    pass


def migrate(url: str, directory: str, table: str = "schema_migrations",
            lock_timeout: str = "60s", retry_timeout: float = 0, retry_initial_delay: float = 2,
            retry_multiplier: float = 1.5, retry_max_delay: float = 30,
            advisory_lock_timeout: Optional[float] = 60) -> list[str]:
    """Apply the *.sql files of `directory` that are not yet recorded in `table`, in name order.

    `lock_timeout` is the Postgres setting of the same name ("10s", "500ms", "0" for no limit): how long a
    statement waits for a table or row lock held by someone else before failing.
    A file that fails on a lock timeout or a deadlock is retried after `retry_initial_delay` seconds, then
    after delays growing by `retry_multiplier` up to `retry_max_delay`, until `retry_timeout` seconds
    (counted from the file's first attempt) would be exceeded; then the error is raised.
    The default `retry_timeout=0` means no retry.
    `advisory_lock_timeout` is how many seconds to wait for another migrator holding the migration lock
    (polled every second) before raising MigrationError; None waits forever.
    Returns the names of the files applied by this call.
    """
    files = [(f.name, f.read_text(encoding="utf-8")) for f in sorted(Path(directory).glob("*.sql"))]
    tbl = sql.Identifier(table)

    with psycopg.connect(url, autocommit=True) as conn:
        # Session-level advisory lock: Postgres drops it as soon as the connection dies
        # (kill -9, OOM, network loss), and closing the connection below releases it.
        _acquire_lock(conn, table, advisory_lock_timeout)
        conn.execute("SELECT set_config('lock_timeout', %s, false)", (lock_timeout,))

        conn.execute(sql.SQL(
            "CREATE TABLE IF NOT EXISTS {} ("
            "name text PRIMARY KEY, sha1 char(40) NOT NULL, applied_at timestamptz NOT NULL DEFAULT now())"
        ).format(tbl))
        applied = dict(conn.execute(sql.SQL("SELECT name, sha1 FROM {}").format(tbl)).fetchall())

        pending = []
        for name, content in files:
            sha1 = hashlib.sha1(content.encode("utf-8")).hexdigest()
            if name not in applied:
                pending.append((name, content, sha1))
            elif applied[name] != sha1:
                raise MigrationError(f"{name} was modified after being applied (recorded sha1 {applied[name]}, now {sha1})")

        for name, content, sha1 in pending:
            delays = _delays(time.monotonic(), retry_timeout, retry_initial_delay, retry_multiplier, retry_max_delay)
            _apply(conn, tbl, name, content, sha1, delays)
        return [name for name, _, _ in pending]


def _acquire_lock(conn, table, timeout):
    deadline = None if timeout is None else time.monotonic() + timeout
    while not conn.execute("SELECT pg_try_advisory_lock(hashtext(%s))", (table,)).fetchone()[0]:
        if deadline is not None and time.monotonic() >= deadline:
            raise MigrationError(f"another migration holds the lock on {table}, gave up after {timeout}s")
        log.info("waiting for the migration lock on %s", table)
        time.sleep(LOCK_POLL_SECONDS)


def _delays(start, timeout, initial, multiplier, max_delay):
    delay = initial
    while time.monotonic() + delay <= start + timeout:
        yield delay
        delay = min(delay * multiplier, max_delay)


def _apply(conn, tbl, name, content, sha1, delays):
    while True:
        log.info("applying %s", name)
        try:
            with conn.transaction():
                conn.execute(content)
                conn.execute(sql.SQL("INSERT INTO {} (name, sha1) VALUES (%s, %s)").format(tbl), (name, sha1))
            return
        except (LockNotAvailable, DeadlockDetected) as e:
            delay = next(delays, None)
            if delay is None:
                log.error("giving up on %s", name)
                raise
            log.warning("%s failed (%s), retrying in %.2fs", name, type(e).__name__, delay)
            time.sleep(delay)


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(message)s")
    if len(sys.argv) != 3:
        sys.exit("usage: python db_migration.py <url> <migrations-dir>")
    migrate(sys.argv[1], sys.argv[2])
