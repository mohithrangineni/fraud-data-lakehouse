-- Mart: customer dimension with lifetime fraud aggregates.
select
    c.customer_id,
    c.home_country,
    c.account_age_days,
    c.credit_limit_usd,
    coalesce(v.total_transactions, 0) as total_transactions,
    coalesce(v.total_amount_usd, 0) as total_amount_usd,
    coalesce(v.fraud_transactions, 0) as fraud_transactions,
    coalesce(v.avg_risk_score, 0) as avg_risk_score
from {{ ref('stg_customers') }} as c
left join (
    select
        customer_id,
        count(*) as total_transactions,
        sum(amount_usd) as total_amount_usd,
        sum(fraud_flag) as fraud_transactions,
        avg(risk_score) as avg_risk_score
    from {{ ref('stg_transactions') }}
    group by customer_id
) as v on c.customer_id = v.customer_id
