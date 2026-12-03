import json
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from src.streaming import JsonlConsumer, JsonlProducer, run_streaming, score_event  # noqa: E402


def test_producer_appends_jsonl(tmp_path):
    queue = tmp_path / "events.jsonl"
    producer = JsonlProducer(queue)
    assert producer.produce([{"a": 1}, {"a": 2}]) == 2
    assert len(queue.read_text().splitlines()) == 2
    assert json.loads(queue.read_text().splitlines()[0]) == {"a": 1}


def test_consumer_resumes_from_committed_offset(tmp_path):
    queue = tmp_path / "events.jsonl"
    offset = tmp_path / "offset.txt"
    JsonlProducer(queue).produce([{"a": 1}, {"a": 2}, {"a": 3}])
    consumer = JsonlConsumer(queue, offset)
    assert len(consumer.consume()) == 3
    # Second consume reads nothing new — offset was committed.
    assert consumer.consume() == []
    JsonlProducer(queue).produce([{"a": 4}])
    assert len(consumer.consume()) == 1


def test_score_event_flags_high_risk():
    event = {"transaction_id": "STRM-000001", "customer_id": "CUST-0001",
             "home_country": "US", "merchant_id": "MERC-001",
             "timestamp": "2026-12-02 02:00:00", "amount_usd": 8000.0,
             "merchant_category": "crypto", "channel": "online",
             "device_id": "DEV-0001", "country": "GB"}
    scored = score_event(event)
    assert scored["risk_score"] >= 70
    assert scored["fraud_flag"] == 1


def test_run_streaming_end_to_end(generated_data):
    result = run_streaming(n_events=20, cfg=generated_data)
    assert result["produced"] == 20
    assert result["consumed"] == 20
    assert Path(result["output"]).exists()
