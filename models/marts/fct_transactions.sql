-- Mart: fact table — one row per scored transaction, enriched with customer data.
select
    t.transaction_id,
    t.customer_id,
    t.merchant_id,
    t.transaction_ts,
    t.transaction_date,
    t.amount_usd,
    t.currency,
    t.merchant_category,
    t.channel,
    t.device_id,
    t.country,
    c.home_country,
    case when t.country <> c.home_country then 1 else 0 end as is_foreign,
    t.is_high_value,
    t.is_night,
    t.txns_last_hour,
    t.risk_score,
    t.fraud_flag
from {{ ref('stg_transactions') }} as t
left join {{ ref('stg_customers') }} as c
    on t.customer_id = c.customer_id
