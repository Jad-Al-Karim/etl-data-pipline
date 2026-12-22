"""PostgreSQL access: migrations and an idempotent, reconnecting writer."""
import logging
import pathlib
import time

import psycopg2

log = logging.getLogger(__name__)

MIGRATION_LOCK_ID = 727_001  # arbitrary, fixed app-wide advisory lock key


class TransientError(Exception):
    """Temporary failure (DB down, broker down); retry the same message."""


class PoisonError(Exception):
    """This particular message can never be stored; send it to the DLQ."""


def connect(dsn, retries=None, delay_s=2.0, stop=None, on_wait=None):
    """Connect, retrying until *retries* is exhausted (None = until stopped)."""
    attempt = 0
    while True:
        attempt += 1
        try:
            return psycopg2.connect(dsn, connect_timeout=5)
        except psycopg2.OperationalError as exc:
            if (retries is not None and attempt >= retries) or (stop and stop.is_set()):
                raise
            log.warning("PostgreSQL not ready (attempt %d): %s", attempt, str(exc).strip())
            if on_wait:
                on_wait()
            time.sleep(delay_s) if stop is None else stop.wait(delay_s)


def run_migrations(conn, migrations_dir):
    """Apply unapplied *.sql files in name order, each in its own transaction."""
    files = sorted(pathlib.Path(migrations_dir).glob("*.sql"))
    if not files:
        raise RuntimeError(f"no migration files found in {migrations_dir}")
    with conn.cursor() as cur:
        cur.execute("SELECT pg_advisory_lock(%s)", (MIGRATION_LOCK_ID,))
        try:
            cur.execute(
                "CREATE TABLE IF NOT EXISTS schema_migrations ("
                " version TEXT PRIMARY KEY, applied_at TIMESTAMPTZ NOT NULL DEFAULT now())"
            )
            conn.commit()
            cur.execute("SELECT version FROM schema_migrations")
            done = {row[0] for row in cur.fetchall()}
            conn.commit()
            for path in files:
                if path.name in done:
                    continue
                log.info("Applying migration %s", path.name)
                try:
                    cur.execute(path.read_text(encoding="utf-8"))
                    cur.execute("INSERT INTO schema_migrations (version) VALUES (%s)", (path.name,))
                    conn.commit()
                except Exception:
                    conn.rollback()
                    raise
        finally:
            cur.execute("SELECT pg_advisory_unlock(%s)", (MIGRATION_LOCK_ID,))
            conn.commit()


INSERT_SQL = (
    "INSERT INTO crypto_prices (event_id, symbol, price, recorded_at) "
    "VALUES (%s, %s, %s, %s) ON CONFLICT (event_id) DO NOTHING"
)


class Store:
    """Writes events; reconnects lazily after connection loss."""

    def __init__(self, dsn, stop=None):
        self._dsn, self._stop, self._conn = dsn, stop, None

    def _ensure(self):
        if self._conn is None or self._conn.closed:
            try:
                self._conn = connect(self._dsn, retries=1)
            except psycopg2.OperationalError as exc:
                raise TransientError(f"cannot connect to PostgreSQL: {exc}") from exc
        return self._conn

    def close(self):
        if self._conn is not None and not self._conn.closed:
            self._conn.close()
        self._conn = None

    def insert(self, event):
        """Insert one event. Returns True if a row was written, False if it already existed."""
        try:
            conn = self._ensure()
            with conn.cursor() as cur:
                cur.execute(INSERT_SQL, (event.event_id, event.symbol, event.price, event.recorded_at))
                written = cur.rowcount == 1
            conn.commit()
            return written
        except (psycopg2.OperationalError, psycopg2.InterfaceError) as exc:
            self.close()  # drop the broken connection; the next call reconnects
            raise TransientError(f"database connection problem: {exc}") from exc
        except (psycopg2.DataError, psycopg2.IntegrityError) as exc:
            self._rollback()
            raise PoisonError(f"database rejected the row: {exc}") from exc
        except (ValueError, TypeError, OverflowError) as exc:
            # psycopg2 refuses to adapt the value (e.g. NUL byte): it can never succeed.
            self._rollback()
            raise PoisonError(f"value cannot be stored: {exc}") from exc
        except psycopg2.Error as exc:
            self._rollback()
            raise TransientError(f"database error: {exc}") from exc

    def _rollback(self):
        try:
            if self._conn is not None and not self._conn.closed:
                self._conn.rollback()
        except psycopg2.Error:
            self.close()
