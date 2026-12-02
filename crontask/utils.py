import contextlib
import hashlib
import threading
import time

from crontask.conf import get_settings

try:
    import psycopg
except ImportError:
    psycopg = None

try:
    import redis
except ImportError:
    redis = None

__all__ = ["LockError", "LockNotOwnedError", "lock"]


class LockError(Exception):
    """Base exception for lock failures."""


class LockNotOwnedError(LockError):
    """The lock is no longer owned by this scheduler."""


def _key(name: str) -> int:
    """
    Stable 64-bit signed integer key, e.g. for PostgreSQL advisory locks.

    Python's built-in hash() must not be used, as it is seeded per process.
    """
    digest = hashlib.sha1(name.encode(), usedforsecurity=False).digest()
    return int.from_bytes(digest[:8], "big", signed=True)


class FakeLock:
    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc_val, exc_tb):
        pass

    def extend(self, additional_time=None, replace_ttl=False):
        return True


class RedisLock:
    """Translate `redis`'s exceptions into the shared lock exceptions."""

    def __init__(self, redis_lock):
        self._redis_lock = redis_lock

    def __enter__(self):
        try:
            return self._redis_lock.__enter__()
        except redis.exceptions.LockNotOwnedError as e:
            raise LockNotOwnedError from e
        except redis.exceptions.LockError as e:
            raise LockError from e

    def __exit__(self, exc_type, exc_val, exc_tb):
        try:
            return self._redis_lock.__exit__(exc_type, exc_val, exc_tb)
        except redis.exceptions.LockNotOwnedError as e:
            raise LockNotOwnedError from e
        except redis.exceptions.LockError as e:
            raise LockError from e

    def extend(self, additional_time=None, replace_ttl=False):
        try:
            return self._redis_lock.extend(additional_time, replace_ttl)
        except redis.exceptions.LockNotOwnedError as e:
            raise LockNotOwnedError from e
        except redis.exceptions.LockError as e:
            raise LockError from e


class PostgresLock:
    """
    Session-level advisory lock, i.e. ownership is tied to the session.

    A lock is released when its connection is closed, which also happens
    when the process crashes. As such, there is no TTL and no way to
    extend the lock, `extend` only pings the connection to check that the
    lock is still owned.
    """

    def __init__(self, url, key, blocking_timeout):
        self._url = url
        self._key = key
        self._blocking_timeout = blocking_timeout
        self._conn = None
        self._threading_lock = threading.Lock()

    def __enter__(self):
        if self._conn is not None:
            msg = "Lock is already held by this process."
            raise LockError(msg)
        self._conn = psycopg.connect(self._url, autocommit=True)
        deadline = time.monotonic() + self._blocking_timeout
        while True:
            if self._try_lock():
                return self
            if time.monotonic() > deadline:
                self._close()
                msg = "Unable to acquire lock within the time specified."
                raise LockError(msg)
            time.sleep(0.1)

    def __exit__(self, exc_type, exc_val, exc_tb):
        try:
            with self._threading_lock, self._conn.cursor() as cursor:
                cursor.execute("SELECT pg_advisory_unlock(%s)", (self._key,))
        except psycopg.Error:
            # Releasing is only a courtesy, the lock is released when
            # the session ends either way.
            pass
        finally:
            self._close()

    def _try_lock(self) -> bool:
        with self._threading_lock, self._conn.cursor() as cursor:
            cursor.execute("SELECT pg_try_advisory_lock(%s)", (self._key,))
            return cursor.fetchone()[0]

    def _close(self):
        with self._threading_lock:
            if self._conn is not None:
                with contextlib.suppress(psycopg.Error):
                    self._conn.close()
                self._conn = None

    def extend(self, additional_time=None, replace_ttl=False):
        """Ping the connection to make sure the lock is still owned."""
        conn = self._conn
        if conn is None:
            msg = "The lock connection is closed."
            raise LockNotOwnedError(msg)
        try:
            with self._threading_lock, conn.cursor() as cursor:
                cursor.execute("SELECT 1")
                cursor.fetchone()
        except psycopg.Error as e:
            raise LockNotOwnedError from e
        return True


if redis_url := get_settings().REDIS_URL:
    import redis  # Raise ImportError, don't fail with a cryptic error later.

    redis_client = redis.Redis.from_url(redis_url)
    lock = RedisLock(
        redis_client.lock(
            "crontask-lock",
            blocking_timeout=get_settings().LOCK_BLOCKING_TIMEOUT,
            timeout=get_settings().LOCK_TIMEOUT,
            thread_local=False,
        )
    )
elif postgres_url := get_settings().POSTGRES_URL:
    import psycopg  # Raise ImportError, don't fail with a cryptic error later.

    lock = PostgresLock(
        postgres_url,
        key=_key("crontask-lock"),
        blocking_timeout=get_settings().LOCK_BLOCKING_TIMEOUT,
    )
else:
    lock = FakeLock()


def extend_lock(lock, scheduler):
    """Extend the lock for a scheduler or shut it down."""
    try:
        lock.extend(get_settings().LOCK_TIMEOUT, True)
    except LockError:
        # `extend_lock` runs inside a scheduler worker thread;
        # shutdown must be done from there to avoid a deadlock on the lock.
        scheduler.shutdown(wait=False)
        raise
