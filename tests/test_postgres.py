"""
Tests for the PostgreSQL advisory lock backend.

These tests require a real PostgreSQL server, as there is no faithful
in-memory fake for advisory locks. They are skipped unless a server is
provided through ``POSTGRES_URL`` and ``psycopg`` is installed.
"""

import importlib
import io
import subprocess
import sys
import threading
import time
from unittest.mock import MagicMock, Mock

import pytest
from crontask import utils
from django.core.management import call_command
from django.test import override_settings

psycopg = pytest.importorskip("psycopg", reason="psycopg is not installed")
pytestmark = pytest.mark.skipif(
    not utils.get_settings().POSTGRES_URL, reason="POSTGRES_URL is not set"
)


@pytest.fixture
def postgres_url():
    return utils.get_settings().POSTGRES_URL


def make_lock(key_name, blocking_timeout=0):
    return utils.PostgresLock(
        utils.get_settings().POSTGRES_URL,
        key=utils._key(key_name),
        blocking_timeout=blocking_timeout,
    )


def test_try_lock__different_keys_independent(postgres_url):
    """Locks with different keys do not exclude each other."""
    with make_lock("crontask-test-lock-a"), make_lock("crontask-test-lock-b"):
        pass


def test_try_lock__excluded(postgres_url):
    """A held lock cannot be acquired by another instance."""
    with (
        make_lock("crontask-test-lock"),
        pytest.raises(utils.LockError, match="Unable to acquire lock"),
        make_lock("crontask-test-lock"),
    ):
        pass


def test_try_lock__released(postgres_url):
    """The lock is available again immediately after release."""
    with make_lock("crontask-test-lock"):
        pass
    with make_lock("crontask-test-lock"):
        pass


def test_try_lock__reentrant_raises(postgres_url):
    """The same lock instance cannot be entered twice."""
    lock = make_lock("crontask-test-lock")
    with lock, pytest.raises(utils.LockError, match="already held"):
        lock.__enter__()


def test_try_lock__blocking(postgres_url):
    """The poll loop acquires the lock as soon as the holder releases it."""
    key = "crontask-test-lock"
    holder = make_lock(key)
    holder.__enter__()

    def release():
        time.sleep(0.3)
        holder.__exit__(None, None, None)

    thread = threading.Thread(target=release)
    thread.start()
    try:
        start = time.monotonic()
        with make_lock(key, blocking_timeout=5):
            assert time.monotonic() - start >= 0.2
    finally:
        thread.join()


def test_extend_lock__alive(postgres_url):
    lock = make_lock("crontask-test-lock", blocking_timeout=5)
    with lock:
        assert lock.extend() is True


def test_extend_lock__dead_connection(postgres_url):
    """A dead session means the lock is no longer owned."""
    scheduler = Mock()
    lock = make_lock("crontask-test-lock")
    with lock:
        lock._conn.close()  # Simulate a lost session.
        with pytest.raises(utils.LockNotOwnedError):
            utils.extend_lock(lock, scheduler)
    scheduler.shutdown.assert_called_once_with(wait=False)


def test_command__locked(postgres_url, monkeypatch):
    """Another scheduler already holds the lock."""
    with make_lock("crontask-lock"):
        monkeypatch.setattr(utils, "lock", make_lock("crontask-lock"))
        monkeypatch.setattr(
            "crontask.management.commands.crontask.Command.launch_scheduler",
            lambda *args, **kwargs: None,
        )
        with io.StringIO() as stderr:
            call_command("crontask", stderr=stderr)
            assert "Another scheduler is already running." in stderr.getvalue()


def test_selection__postgres_when_redis_unset(postgres_url):
    with override_settings(CRONTASK={"POSTGRES_URL": postgres_url}):
        module = importlib.reload(utils)
        assert isinstance(module.lock, utils.PostgresLock)
    importlib.reload(utils)


def test_selection__redis_precedence(postgres_url):
    """Redis is preferred when both URLs are configured."""
    with override_settings(
        CRONTASK={"REDIS_URL": "redis:///0", "POSTGRES_URL": postgres_url}
    ):
        module = importlib.reload(utils)
        assert isinstance(module.lock, utils.RedisLock)
    importlib.reload(utils)


def test_selection__fake_when_neither_set():
    with override_settings(CRONTASK={}):
        module = importlib.reload(utils)
        assert isinstance(module.lock, utils.FakeLock)
    importlib.reload(utils)


def test_redis_lock__translates_exceptions(postgres_url):
    """Redis lock errors surface as the shared lock exceptions."""
    import redis as redis_module

    with override_settings(CRONTASK={"REDIS_URL": "redis:///0"}):
        importlib.reload(utils)
        for error, expected in [
            (
                redis_module.exceptions.LockNotOwnedError,
                utils.LockNotOwnedError,
            ),
            (redis_module.exceptions.LockError, utils.LockError),
        ]:
            lock = MagicMock()
            lock.__enter__.side_effect = error()
            lock.__exit__.side_effect = error()
            lock.extend.side_effect = error()
            redis_lock = utils.RedisLock(lock)
            scheduler = Mock()
            with pytest.raises(expected):
                redis_lock.__enter__()
            with pytest.raises(expected):
                redis_lock.__exit__(None, None, None)
            with pytest.raises(expected):
                utils.extend_lock(redis_lock, scheduler)
            scheduler.shutdown.assert_called_once_with(wait=False)
    importlib.reload(utils)


def test_extend__closed_lock(postgres_url):
    """Extending a released lock means it is no longer owned."""
    lock = make_lock("crontask-test-lock")
    with lock:
        pass
    with pytest.raises(utils.LockNotOwnedError):
        lock.extend()


def test_crash_releases_lock(postgres_url):
    """A SIGKILLed holder releases the lock with its session."""
    code = (
        "import psycopg, time\n"
        f"conn = psycopg.connect({postgres_url!r}, autocommit=True)\n"
        "cur = conn.cursor()\n"
        "cur.execute('SELECT pg_advisory_lock(%s)', "
        f"({utils._key('crontask-test-lock')},))\n"
        "print('locked', flush=True)\n"
        "time.sleep(60)\n"
    )
    holder = subprocess.Popen(
        [sys.executable, "-c", code],
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
    )
    try:
        assert holder.stdout.readline().strip() == "locked"
        with pytest.raises(utils.LockError), make_lock("crontask-test-lock"):
            pass
        holder.kill()
        holder.wait(timeout=10)
        with make_lock("crontask-test-lock"):
            pass  # Free immediately after the holder was killed.
    finally:
        if holder.poll() is None:
            holder.kill()
            holder.wait()
