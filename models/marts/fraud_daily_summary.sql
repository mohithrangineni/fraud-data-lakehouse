-- Mart: daily fraud summary (mirrors data/processed/fraud_summary.csv).
select
    transaction_date,
    count(*) as total_transactions,
    round(sum(amount_usd), 2) as total_amount_usd,
    sum(fraud_flag) as fraud_transactions,
    round(sum(fraud_flag) * 1.0 / count(*), 4) as fraud_rate,
    round(avg(risk_score), 2) as avg_risk_score,
    sum(is_high_value) as high_value_transactions
from {{ ref('fct_transactions') }}
group by transaction_date
order by transaction_date
