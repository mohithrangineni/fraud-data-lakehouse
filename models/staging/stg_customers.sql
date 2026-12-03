-- Staging: synthetic customers.
select
    customer_id,
    home_country,
    cast(account_age_days as int) as account_age_days,
    cast(credit_limit_usd as decimal(12, 2)) as credit_limit_usd
from {{ source('lakehouse', 'customers') }}
