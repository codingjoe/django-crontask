import logging

from crontask.conf import get_settings

__all__ = ["LockError", "LockJobLogFilter", "lock"]


class FakeLock:
    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc_val, exc_tb):
        pass

    def extend(self, additional_time=None, replace_ttl=False):
        return True


if redis_url := get_settings().REDIS_URL:
    import redis
    from redis.exceptions import LockError, LockNotOwnedError

    redis_client = redis.Redis.from_url(redis_url)
    lock = redis_client.lock(
        "crontask-lock",
        blocking_timeout=get_settings().LOCK_BLOCKING_TIMEOUT,
        timeout=get_settings().LOCK_TIMEOUT,
        thread_local=False,
    )
else:

    class LockError(Exception):
        pass

    class LockNotOwnedError(LockError):
        pass

    lock = FakeLock()


class LockJobLogFilter(logging.Filter):
    """Suppress APScheduler info logs for the lock extension job."""

    EXECUTOR_ALIAS = "lock"
    JOB_NAME = "crontask.utils.lock.extend"

    @classmethod
    def install(cls):
        """Add the filter to the lock executor logger."""
        logger = logging.getLogger(f"apscheduler.executors.{cls.EXECUTOR_ALIAS}")
        if not any(isinstance(item, cls) for item in logger.filters):
            logger.addFilter(cls())

    def filter(self, record: logging.LogRecord) -> bool:
        if record.levelno >= logging.WARNING:
            return True
        job = record.args[0] if isinstance(record.args, tuple) and record.args else None
        return getattr(job, "name", None) != self.JOB_NAME


def extend_lock(lock, scheduler):
    """Extend the lock for a scheduler or shut it down."""
    try:
        lock.extend(get_settings().LOCK_TIMEOUT, True)
    except LockError:
        # `extend_lock` runs inside a scheduler worker thread;
        # shutdown must be done from there to avoid a deadlock on the lock.
        scheduler.shutdown(wait=False)
        raise
