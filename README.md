# lib-python-db-migration

Minimal PostgreSQL migrations: plain `.sql` files, one module (~50 lines), one dependency (`psycopg`).

## Install

```
uv add "db-migration @ git+https://github.com/ledoyen/lib-python-db-migration.git"
```

Or copy `db_migration.py` into your project.

## Use

Put your migrations in your own repo, named so that alphabetical order is the execution order:

```
migrations/
  001_create_users.sql
  002_add_email.sql
```

```python
from db_migration import migrate

applied = migrate("postgresql://user:pw@host:5432/mydb", "migrations")  # names applied by this call
```

Or from a shell / init container:

```
python db_migration.py "postgresql://user:pw@host:5432/mydb" migrations
```

```python
migrate(url, directory, table="schema_migrations", lock_timeout="60s", retry_timeout=0,
        retry_initial_delay=2, retry_multiplier=1.5, retry_max_delay=30, advisory_lock_timeout=60)
```

- `table`: state table name; use a different one per app to keep their states apart in one database.
- `lock_timeout`: Postgres `lock_timeout` for the migration session (`"500ms"`, `"30s"`, `"0"` = no limit). A statement waiting longer than this for a table or row lock held by someone else fails with `LockNotAvailable`.
- `retry_timeout`, `retry_initial_delay`, `retry_multiplier`, `retry_max_delay`: exponential backoff, as `ExponentialBackOff` in lib-db-migration. A file that fails on a lock timeout or a deadlock is rolled back and run again after `retry_initial_delay` seconds, then after delays multiplied by `retry_multiplier` (2s, 3s, 4.5s, ... never above `retry_max_delay`), until the next delay would go past `retry_timeout` seconds counted from the file's first attempt; then the original error is raised. The default `retry_timeout=0` means no retry. Other errors are never retried.
- `advisory_lock_timeout`: seconds to wait for another migrator holding the migration lock (`None` = forever). Not to be confused with `lock_timeout`.

Set a finite `lock_timeout` together with `retry_timeout`: a migration blocked behind a long query fails fast and retries instead of stalling a deployment.

## What it does

1. Takes a Postgres advisory lock by polling `pg_try_advisory_lock` every second on a dedicated connection. A concurrent `migrate` waits until the lock is free, up to `advisory_lock_timeout`.
2. Creates the state table if missing: `name`, `sha1`, `applied_at`.
3. Compares the sha1 of every file already recorded. If one changed, it raises `MigrationError` and applies nothing.
4. Runs each new file, in name order, in its own transaction together with its state row. A failing file is rolled back, not recorded, and stops the run; earlier files stay applied.
5. Closes the connection, which releases the lock.

The lock is bound to the database session: if the process dies (`kill -9`, OOM kill, lost network), Postgres releases it once it notices the connection is gone. Nothing to clean up by hand. Caveat: Postgres only notices while the backend is idle or, with `client_connection_check_interval` set (PG 14+), while it runs a long statement.

## Rules for migration files

- Never edit a file once applied; add a new one.
- A file is sent to Postgres as one multi-statement script inside a transaction. Statements that cannot run in a transaction (`CREATE INDEX CONCURRENTLY`, `ALTER TYPE ... ADD VALUE` on old versions) are not supported.
- A new file whose name sorts before already-applied ones is still applied.
- Files removed from the directory are ignored.
- Files are read as UTF-8 with line endings normalized to `\n`, so git autocrlf does not change the sha1.

## Tests

Needs Docker (testcontainers starts a throwaway `postgres:18`):

```
uv run pytest
```
