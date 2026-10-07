-- Processed positions after mark-to-market. Account is the portfolio id used downstream.
with source as (
    select * from {{ source('fincore_raw', 'portfolio') }}
)

select
    nullif(trim(position_id::text), '') as position_id,
    coalesce(
        nullif(trim(as_of_date::text), '')::date,
        (nullif(trim(snapshot_ts::text), '')::timestamptz at time zone 'UTC')::date
    ) as as_of_date,
    nullif(trim(snapshot_ts::text), '')::timestamptz as snapshot_ts,
    nullif(trim(account_id::text), '') as account_id,
    coalesce(nullif(trim(book::text), ''), '') as book,
    coalesce(nullif(lower(trim(asset_class::text)), ''), '') as asset_class,
    nullif(trim(instrument_id::text), '') as instrument_id,
    nullif(
        regexp_replace(upper(trim(symbol::text)), '[^A-Z0-9]', '', 'g'),
        ''
    ) as symbol,
    coalesce(nullif(trim(exchange::text), ''), '') as exchange,
    coalesce(nullif(upper(trim(currency::text)), ''), '') as currency,
    nullif(trim(position_quantity::text), '')::numeric(28, 8) as position_quantity,
    nullif(trim(cost_price::text), '')::numeric(28, 8) as cost_price,
    nullif(trim(market_price::text), '')::numeric(28, 8) as market_price,
    nullif(trim(cost_value::text), '')::numeric(28, 8) as cost_value,
    nullif(trim(market_value::text), '')::numeric(28, 8) as market_value,
    nullif(trim(unrealized_pnl::text), '')::numeric(28, 8) as unrealized_pnl,
    nullif(trim(contract_multiplier::text), '')::numeric(18, 4) as contract_multiplier,
    coalesce(nullif(trim(price_convention::text), ''), '') as price_convention,
    coalesce(nullif(trim(custodian::text), ''), '') as custodian,
    nullif(trim(max_position_qty::text), '')::numeric(28, 8) as max_position_qty,
    nullif(trim(max_notional_usd::text), '')::numeric(28, 8) as max_notional_usd,
    nullif(trim(var_limit_usd::text), '')::numeric(28, 8) as var_limit_usd,
    nullif(trim(close_price::text), '')::numeric(28, 8) as close_price,
    nullif(trim(fx_rate_to_usd::text), '')::numeric(28, 8) as fx_rate_to_usd,
    nullif(trim(price_scale::text), '')::numeric(28, 8) as price_scale,
    nullif(trim(mtm_usd::text), '')::numeric(28, 8) as mtm_usd,
    nullif(trim(loaded_at::text), '')::timestamptz as loaded_at
from source
