-- Intermediate: per-customer, per-day velocity features.
-- (The batch pipeline already computes txns_last_hour; this model
-- recomputes the daily view in SQL so analysts can audit it.)
select
    customer_id,
    transaction_date,
    count(*) as txn_count,
    sum(amount_usd) as total_amount_usd,
    max(amount_usd) as max_amount_usd,
    sum(fraud_flag) as fraud_count,
    avg(risk_score) as avg_risk_score
from {{ ref('stg_transactions') }}
group by customer_id, transaction_date
