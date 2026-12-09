"""Sink error handling without Postgres or Kafka: a transient Postgres error is
retried, a data error is not, and a failed DLQ write fails the batch."""

from datetime import datetime
from unittest.mock import MagicMock

import psycopg2
import pytest

import streaming_job

ROW = {
    "symbol": "BTC-USD",
    "window_start": datetime(2026, 7, 1, 10, 12),
    "window_end": datetime(2026, 7, 1, 10, 13),
    "open": 100.0, "high": 101.0, "low": 99.0, "close": 100.5, "volume": 2.0,
}


class _Batch:
    def collect(self):
        return [ROW]


def _flaky_connect(failures, error=psycopg2.OperationalError):
    calls = {"n": 0}

    def connect():
        calls["n"] += 1
        if calls["n"] <= failures:
            raise error("server closed the connection unexpectedly")
        return MagicMock()  # works as a context manager, cursor() and close()

    return connect, calls


@pytest.fixture(autouse=True)
def _fast(monkeypatch):
    monkeypatch.setattr(streaming_job, "PG_RETRY_DELAY_S", 0)
    inserts = []
    monkeypatch.setattr(streaming_job, "execute_values",
                        lambda cur, sql, rows: inserts.append((sql, rows)))
    return inserts


def test_transient_postgres_error_is_retried(monkeypatch, _fast):
    connect, calls = _flaky_connect(failures=2)
    monkeypatch.setattr(streaming_job, "_pg_connect", connect)
    streaming_job.make_sink(threshold=1.0)(_Batch(), 7)
    assert calls["n"] == 3
    assert len(_fast) == 1 and _fast[0][1][0][0] == "BTC-USD"


def test_postgres_down_for_good_still_fails_the_batch(monkeypatch):
    connect, calls = _flaky_connect(failures=99)
    monkeypatch.setattr(streaming_job, "_pg_connect", connect)
    with pytest.raises(psycopg2.OperationalError):
        streaming_job.make_sink(threshold=1.0)(_Batch(), 7)
    assert calls["n"] == streaming_job.PG_ATTEMPTS


def test_data_errors_are_not_retried(monkeypatch):
    connect, calls = _flaky_connect(failures=99, error=psycopg2.DataError)
    monkeypatch.setattr(streaming_job, "_pg_connect", connect)
    with pytest.raises(psycopg2.DataError):
        streaming_job.make_sink(threshold=1.0)(_Batch(), 7)
    assert calls["n"] == 1


def test_failed_dlq_write_fails_the_batch(monkeypatch):
    batch = MagicMock()
    batch.persist.return_value = batch
    batch.count.return_value = 2
    writer = batch.selectExpr.return_value.write.format.return_value
    writer.option.return_value.option.return_value.save.side_effect = RuntimeError("kafka down")
    connect, calls = _flaky_connect(failures=0)
    monkeypatch.setattr(streaming_job, "_pg_connect", connect)
    with pytest.raises(RuntimeError):
        streaming_job.make_malformed_logger()(batch, 3)
    assert calls["n"] == 0  # not counted as handled
