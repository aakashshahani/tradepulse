"""Late-row counting from the streaming query listener.

The listener receives every completed micro-batch's progress, so every batch's
watermark drops are counted, including two batches that finish between two polls
of lastProgress (the old polling path read only the later one).
"""

import json
import uuid
from types import SimpleNamespace

from prometheus_client import REGISTRY

import streaming_job
from streaming_job import HeartbeatListener

QID = uuid.uuid4()


def _late(name):
    return REGISTRY.get_sample_value(
        "tradepulse_spark_late_rows_dropped_total", {"query": name}
    ) or 0.0


def _event(batch_id, dropped):
    progress = {
        "id": str(QID),
        "batchId": batch_id,
        "numInputRows": 120,
        "stateOperators": [
            {"operatorName": "stateStoreSave", "numRowsTotal": 6,
             "numRowsDroppedByWatermark": dropped},
        ],
    }
    return SimpleNamespace(progress=SimpleNamespace(id=QID, json=json.dumps(progress)))


def test_every_batch_is_counted_through_the_listener(monkeypatch):
    monkeypatch.setattr(streaming_job, "touch_heartbeat", lambda: None)
    listener = HeartbeatListener({str(QID): "test-candles"})
    before = _late("test-candles")
    # batches 41 and 42 complete between two 5 s polls; 43 comes later
    listener.onQueryProgress(_event(41, 3))
    listener.onQueryProgress(_event(42, 0))
    listener.onQueryProgress(_event(43, 2))
    assert _late("test-candles") - before == 5


def test_a_bad_progress_event_never_raises(monkeypatch):
    monkeypatch.setattr(streaming_job, "touch_heartbeat", lambda: None)
    bad = SimpleNamespace(progress=SimpleNamespace(id=QID, json="not json"))
    HeartbeatListener({}).onQueryProgress(bad)  # logged once, not raised
