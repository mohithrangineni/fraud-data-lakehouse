"""Shared rule-based fraud risk scoring.

Used by both the batch pipeline (src/pipeline.py) and the streaming
consumer (src/streaming.py) so the two paths can never drift apart.
Every point is explainable — see README.md for the table.
"""
from __future__ import annotations

HIGH_RISK_CATEGORIES = {"crypto", "gambling"}

FRAUD_THRESHOLD = 70
MAX_SCORE = 100


def score_transaction(
    amount_usd: float,
    hour: int,
    country: str,
    home_country: str | None,
    is_new_device: bool,
    txns_last_hour: int,
    merchant_category: str,
    channel: str,
) -> int:
    """Return a risk score in [0, 100] for one transaction."""
    score = 0
    if amount_usd > 5000:
        score += 35
    elif amount_usd > 1000:
        score += 15
    elif amount_usd > 500:
        score += 5
    if 0 <= hour <= 5:
        score += 10
    if home_country and country != home_country:
        score += 20
    if is_new_device:
        score += 15
    if txns_last_hour > 3:
        score += 25
    if (merchant_category or "").lower() in HIGH_RISK_CATEGORIES:
        score += 10
    if (channel or "").lower() == "online":
        score += 5
    return min(score, MAX_SCORE)


def is_fraud(risk_score: int, threshold: int = FRAUD_THRESHOLD) -> int:
    return 1 if risk_score >= threshold else 0
