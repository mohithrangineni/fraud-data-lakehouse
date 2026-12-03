-- Staging: clean + type the raw scored transactions.
-- Source: {{ source('lakehouse', 'transactions') }} (partitioned lakehouse output)
select
    transaction_id,
    customer_id,
    merchant_id,
    cast(timestamp as timestamp) as transaction_ts,
    cast(transaction_date as date) as transaction_date,
    cast(amount_usd as decimal(12, 2)) as amount_usd,
    currency,
    merchant_category,
    channel,
    device_id,
    country,
    cast(is_high_value as int) as is_high_value,
    cast(is_night as int) as is_night,
    cast(txns_last_hour as int) as txns_last_hour,
    cast(risk_score as int) as risk_score,
    cast(fraud_flag as int) as fraud_flag
from {{ source('lakehouse', 'transactions') }}
where amount_usd > 0
  and transaction_id is not null
