import logging
from types import SimpleNamespace
from unittest.mock import Mock

import pytest
from crontask import utils


def test_extend_lock():
    lock = Mock()
    scheduler = Mock()
    utils.extend_lock(lock, scheduler)
    assert lock.extend.call_count == 1
    assert scheduler.shutdown.call_count == 0


def test_extend_lock__error():
    lock = Mock()
    lock.extend.side_effect = utils.LockError()
    scheduler = Mock()
    with pytest.raises(utils.LockError):
        utils.extend_lock(lock, scheduler)
    assert lock.extend.call_count == 1
    assert scheduler.shutdown.call_count == 1


def test_extend_lock__error_async_shutdown():
    """
    `extend_lock` runs inside a separate thread which can't join until the job returns.

    See also: https://github.com/codingjoe/django-crontask/pull/53
    """
    lock = Mock()
    lock.extend.side_effect = utils.LockError()
    scheduler = Mock()
    with pytest.raises(utils.LockError):
        utils.extend_lock(lock, scheduler)
    scheduler.shutdown.assert_called_once_with(wait=False)


class TestLockJobLogFilter:
    @staticmethod
    def create_record(level, job_name):
        return logging.LogRecord(
            name=f"apscheduler.executors.{utils.LockJobLogFilter.EXECUTOR_ALIAS}",
            level=level,
            pathname=__file__,
            lineno=0,
            msg='Job "%s" executed successfully',
            args=(SimpleNamespace(name=job_name),),
            exc_info=None,
        )

    def test_filter__lock_job(self):
        log_filter = utils.LockJobLogFilter()
        record = self.create_record(
            logging.INFO,
            utils.LockJobLogFilter.JOB_NAME,
        )
        assert log_filter.filter(record) is False

    def test_filter__other_job(self):
        log_filter = utils.LockJobLogFilter()
        record = self.create_record(logging.INFO, "crontask.tasks.heartbeat")
        assert log_filter.filter(record) is True

    def test_filter__lock_job_error(self):
        log_filter = utils.LockJobLogFilter()
        record = self.create_record(
            logging.ERROR,
            utils.LockJobLogFilter.JOB_NAME,
        )
        assert log_filter.filter(record) is True

    def test_install__idempotent(self):
        utils.LockJobLogFilter.install()
        utils.LockJobLogFilter.install()
        logger = logging.getLogger(
            f"apscheduler.executors.{utils.LockJobLogFilter.EXECUTOR_ALIAS}"
        )
        assert (
            sum(isinstance(item, utils.LockJobLogFilter) for item in logger.filters)
            == 1
        )


class TestFakeLock:
    def test_enter(self):
        fake_lock = utils.FakeLock()
        assert fake_lock.__enter__() is fake_lock

    def test_exit(self):
        fake_lock = utils.FakeLock()
        assert fake_lock.__exit__(None, None, None) is None

    def test_extend(self):
        fake_lock = utils.FakeLock()
        assert fake_lock.extend(additional_time=10, replace_ttl=True)
