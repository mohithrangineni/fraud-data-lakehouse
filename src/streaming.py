"""Kafka-style streaming simulation (no live broker required).

Design mirrors a real Kafka setup:
  * Topic:        `transactions`  (here: a JSONL file, data/streaming/raw_events.jsonl)
  * Producer:     appends one JSON event per line, with an offset (line number)
  * Consumer:     reads from the last committed offset, scores each event
                  with the shared src.risk logic, writes scored events
  * Offsets:      consumer commits its offset to data/streaming/offset.txt,
                  so a re-run resumes instead of reprocessing

To run against real Kafka, swap `JsonlProducer`/`JsonlConsumer` for
kafka-python's KafkaProducer/KafkaConsumer with the same method names —
the scoring and output code does not change.
"""
from __future__ import annotations

import json
import random
from datetime import datetime, timedelta
from pathlib import Path

import pandas as pd

from src.config import load_config, resolve
from src.risk import is_fraud, score_transaction


class JsonlProducer:
    """Append JSON events to the queue file (the 'topic')."""

    def __init__(self, queue_path: Path):
        self.queue_path = queue_path
        self.queue_path.parent.mkdir(parents=True, exist_ok=True)

    def produce(self, events: list[dict]) -> int:
        with open(self.queue_path, "a") as f:
            for event in events:
                f.write(json.dumps(event) + "\n")
        return len(events)


class JsonlConsumer:
    """Read events from the last committed offset and score them."""

    def __init__(self, queue_path: Path, offset_path: Path):
        self.queue_path = queue_path
        self.offset_path = offset_path

    def _committed_offset(self) -> int:
        if self.offset_path.exists():
            try:
                return int(self.offset_path.read_text().strip())
            except ValueError:
                return 0
        return 0

    def consume(self) -> list[dict]:
        if not self.queue_path.exists():
            return []
        offset = self._committed_offset()
        lines = self.queue_path.read_text().splitlines()
        events = [json.loads(line) for line in lines[offset:]]
        # Commit: advance the offset past everything just read.
        self.offset_path.write_text(str(len(lines)))
        return events


def make_event(rng: random.Random, i: int, customers: pd.DataFrame) -> dict:
    cust = customers.iloc[rng.randrange(len(customers))]
    ts = datetime(2026, 12, 2) + timedelta(minutes=rng.randrange(0, 1440))
    event = {
        "transaction_id": f"STRM-{i:06d}",
        "customer_id": str(cust["customer_id"]),
        "home_country": str(cust["home_country"]),
        "merchant_id": f"MERC-{rng.randrange(1, 51):03d}",
        "timestamp": ts.strftime("%Y-%m-%d %H:%M:%S"),
        "amount_usd": round(min(rng.lognormvariate(4.2, 1.1), 12000.0), 2),
        "merchant_category": rng.choice(
            ["grocery", "electronics", "travel", "dining", "retail",
             "crypto", "gambling", "fuel"]),
        "channel": rng.choice(["online", "in_store", "mobile"]),
        "device_id": f"DEV-{rng.randrange(1, 400):04d}",
        "country": str(cust["home_country"]) if rng.random() > 0.15 else "GB",
    }
    # Fraud-pattern injection (~12% of streamed events), mirroring the
    # batch generator: without it, sparse random events almost never
    # stack enough signals to cross the fraud threshold.
    if rng.random() < 0.12:
        home = str(cust["home_country"])
        event.update({
            "timestamp": ts.replace(hour=rng.randrange(0, 6)).strftime("%Y-%m-%d %H:%M:%S"),
            "amount_usd": round(rng.uniform(1500, 9000), 2),
            "merchant_category": rng.choice(["crypto", "gambling"]),
            "channel": "online",
            "device_id": f"DEV-9{rng.randrange(100, 999):03d}",
            "country": "GB" if home != "GB" else "DE",
        })
    return event


def score_event(event: dict) -> dict:
    ts = datetime.strptime(event["timestamp"], "%Y-%m-%d %H:%M:%S")
    score = score_transaction(
        float(event["amount_usd"]), ts.hour, event["country"],
        event.get("home_country"), False, 0,
        event["merchant_category"], event["channel"])
    return {**event, "risk_score": score,
            "fraud_flag": is_fraud(score)}


def run_streaming(n_events: int = 50, seed: int = 7,
                  cfg: dict | None = None) -> dict:
    cfg = cfg or load_config()
    customers = pd.read_csv(resolve(cfg, "raw_customers"))
    rng = random.Random(seed)
    queue = resolve(cfg, "streaming_queue")
    offset_path = queue.parent / "offset.txt"
    # Fresh demo run: reset the queue + offset so results are reproducible.
    if queue.exists():
        queue.unlink()
    if offset_path.exists():
        offset_path.unlink()
    producer = JsonlProducer(queue)
    events = [make_event(rng, i, customers) for i in range(1, n_events + 1)]
    produced = producer.produce(events)
    consumer = JsonlConsumer(queue, offset_path)
    consumed = consumer.consume()
    scored = [score_event(e) for e in consumed]
    out_path = resolve(cfg, "streaming_output")
    out_path.parent.mkdir(parents=True, exist_ok=True)
    pd.DataFrame(scored).to_csv(out_path, index=False)
    flagged = sum(s["fraud_flag"] for s in scored)
    print(f"[stream] produced {produced} events to {queue}")
    print(f"[stream] consumed {len(consumed)} events, flagged {flagged} "
          f"as fraud ({flagged / max(len(scored), 1):.1%})")
    print(f"[stream] wrote {out_path}")
    return {"produced": produced, "consumed": len(consumed),
            "flagged": flagged, "output": str(out_path)}
