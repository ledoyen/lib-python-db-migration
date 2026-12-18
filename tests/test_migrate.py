import subprocess
import sys
import threading
import time
import uuid
from pathlib import Path

import psycopg
import pytest
from testcontainers.community.postgres import PostgresContainer

from db_migration import MigrationError, migrate

ROOT = Path(__file__).resolve().parent.parent


@pytest.fixture(scope="session")
def server():
    """Throwaway Postgres; it notices dead clients quickly so kill -9 releases the lock fast."""
    container = PostgresContainer("postgres:18", driver=None).with_command(
        "postgres -c client_connection_check_interval=200")
    with container as postgres:
        yield postgres.get_connection_url()


@pytest.fixture
def url(server):
    db = "t_" + uuid.uuid4().hex[:8]
    with psycopg.connect(server, autocommit=True) as conn:
        conn.execute(f"CREATE DATABASE {db}")
    return server.rsplit("/", 1)[0] + "/" + db


def write(directory, name, content):
    (directory / name).write_text(content)


def test_applies_in_name_order_then_nothing(url, tmp_path):
    write(tmp_path, "002_insert.sql", "INSERT INTO t VALUES (1); INSERT INTO t VALUES (2);")
    write(tmp_path, "001_create.sql", "CREATE TABLE t (id int);")

    assert migrate(url, tmp_path) == ["001_create.sql", "002_insert.sql"]
    assert migrate(url, tmp_path) == []

    write(tmp_path, "003_more.sql", "INSERT INTO t VALUES (3);")
    assert migrate(url, tmp_path) == ["003_more.sql"]
    with psycopg.connect(url) as conn:
        assert conn.execute("SELECT count(*) FROM t").fetchone()[0] == 3


def test_modified_applied_file_fails_and_applies_nothing(url, tmp_path):
    write(tmp_path, "001_create.sql", "CREATE TABLE t (id int);")
    migrate(url, tmp_path)
    write(tmp_path, "001_create.sql", "CREATE TABLE t (id bigint);")
    write(tmp_path, "002_new.sql", "CREATE TABLE u (id int);")

    with pytest.raises(MigrationError, match="001_create.sql"):
        migrate(url, tmp_path)
    with psycopg.connect(url) as conn:
        assert conn.execute("SELECT to_regclass('u')").fetchone()[0] is None


def test_failing_file_is_rolled_back_and_not_recorded(url, tmp_path):
    write(tmp_path, "001_bad.sql", "CREATE TABLE t (id int); SELECT 1/0;")

    with pytest.raises(psycopg.errors.DivisionByZero):
        migrate(url, tmp_path)
    with psycopg.connect(url) as conn:
        assert conn.execute("SELECT to_regclass('t')").fetchone()[0] is None
        assert conn.execute("SELECT count(*) FROM schema_migrations").fetchone()[0] == 0


def test_lock_is_released_when_process_is_killed(url, tmp_path):
    write(tmp_path, "001_slow.sql", "SELECT pg_sleep(120);")
    holder = subprocess.Popen([sys.executable, str(ROOT / "db_migration.py"), url, str(tmp_path)])
    try:
        with psycopg.connect(url, autocommit=True) as conn:
            while not conn.execute("SELECT 1 FROM pg_locks WHERE locktype = 'advisory'").fetchone():
                time.sleep(0.1)
        holder.kill()
        holder.wait()

        (tmp_path / "001_slow.sql").unlink()
        write(tmp_path, "002_fast.sql", "SELECT 1;")
        start = time.time()
        assert migrate(url, tmp_path) == ["002_fast.sql"]
        assert time.time() - start < 10
    finally:
        holder.kill()


def hold_table_lock(url):
    """Open a transaction that holds an exclusive lock on t until rollback() is called."""
    blocker = psycopg.connect(url)
    blocker.execute("LOCK TABLE t IN ACCESS EXCLUSIVE MODE")
    return blocker


def test_lock_timeout_is_retried_with_growing_delays_until_retry_timeout(url, tmp_path, caplog):
    caplog.set_level("INFO", logger="db_migration")
    write(tmp_path, "001_create.sql", "CREATE TABLE t (id int);")
    migrate(url, tmp_path)
    write(tmp_path, "002_insert.sql", "INSERT INTO t VALUES (1);")
    blocker = hold_table_lock(url)
    try:
        start = time.time()
        with pytest.raises(psycopg.errors.LockNotAvailable):
            migrate(url, tmp_path, lock_timeout="300ms", retry_timeout=2, retry_initial_delay=0.2,
                    retry_multiplier=1.5, retry_max_delay=0.4)
        assert 1.8 < time.time() - start < 6
    finally:
        blocker.rollback()
    assert [r.getMessage().split("retrying in ")[1] for r in caplog.records if "retrying" in r.getMessage()] \
        == ["0.20s", "0.30s", "0.40s"]  # 0.45 capped by retry_max_delay
    assert migrate(url, tmp_path) == ["002_insert.sql"]


def test_lock_timeout_is_retried_until_the_lock_is_released(url, tmp_path):
    write(tmp_path, "001_create.sql", "CREATE TABLE t (id int);")
    migrate(url, tmp_path)
    write(tmp_path, "002_insert.sql", "INSERT INTO t VALUES (1);")
    blocker = hold_table_lock(url)
    threading.Timer(1.5, blocker.rollback).start()

    assert migrate(url, tmp_path, lock_timeout="300ms", retry_timeout=30, retry_initial_delay=0.5, retry_multiplier=1) == ["002_insert.sql"]


def test_deadlock_is_retried(url, tmp_path, caplog):
    caplog.set_level("INFO", logger="db_migration")
    write(tmp_path, "001_create.sql", "CREATE TABLE a (id int); CREATE TABLE b (id int);")
    migrate(url, tmp_path)
    write(tmp_path, "002_lock_ab.sql", "LOCK TABLE a; SELECT pg_sleep(1); LOCK TABLE b;")
    other = psycopg.connect(url)
    other.execute("LOCK TABLE b")

    def finish_deadlock():
        time.sleep(1.5)  # migration holds a and already waits for b; asking for a closes the cycle, and the migration (waiting longest) is the one Postgres aborts
        try:
            other.execute("LOCK TABLE a")
        except psycopg.errors.DeadlockDetected:
            pass
        other.rollback()

    thread = threading.Thread(target=finish_deadlock)
    thread.start()
    assert migrate(url, tmp_path, lock_timeout="0", retry_timeout=10, retry_initial_delay=0.5) == ["002_lock_ab.sql"]
    thread.join()
    assert "DeadlockDetected" in caplog.text


def test_waits_for_another_migrator_then_gives_up_after_timeout(url, tmp_path):
    write(tmp_path, "001_create.sql", "CREATE TABLE t (id int);")
    other = psycopg.connect(url, autocommit=True)
    other.execute("SELECT pg_advisory_lock(hashtext('schema_migrations'))")

    with pytest.raises(MigrationError, match="another migration"):
        migrate(url, tmp_path, advisory_lock_timeout=1.5)

    threading.Timer(1.5, lambda: other.execute("SELECT pg_advisory_unlock(hashtext('schema_migrations'))")).start()
    assert migrate(url, tmp_path, advisory_lock_timeout=10) == ["001_create.sql"]
