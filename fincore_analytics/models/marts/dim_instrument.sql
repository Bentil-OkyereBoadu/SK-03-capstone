-- One row per asset class and symbol. Market data supplies the latest close.
-- The seed supplies static names, multipliers, and identifiers. A bond ticker
-- that matches an equity symbol stays its own row.
with quotes as (
    select distinct on (asset_class, symbol)
        asset_class,
        symbol,
        exchange,
        currency,
        close_price as latest_close_price,
        quote_ts as latest_quote_ts,
        isin,
        issuer,
        coupon_pct,
        maturity,
        underlying,
        expiry
    from {{ ref('stg_market_data') }}
    order by asset_class, symbol, quote_ts desc nulls last, quote_id desc
),

meta as (
    select * from {{ ref('instrument_metadata') }}
)

select
    coalesce(quotes.asset_class, meta.asset_class)
        || '|'
        || coalesce(quotes.symbol, meta.symbol) as instrument_key,
    coalesce(quotes.symbol, meta.symbol) as symbol,
    coalesce(quotes.asset_class, meta.asset_class) as asset_class,
    nullif(meta.instrument_name, '') as instrument_name,
    coalesce(nullif(quotes.exchange, ''), nullif(meta.exchange, '')) as exchange,
    coalesce(nullif(quotes.currency, ''), nullif(meta.currency, '')) as currency,
    nullif(meta.security_type, '') as security_type,
    nullif(meta.contract_multiplier, '')::numeric(18, 4) as contract_multiplier,
    nullif(meta.price_convention, '') as price_convention,
    coalesce(nullif(quotes.underlying, ''), nullif(meta.underlying, '')) as underlying,
    coalesce(
        nullif(quotes.maturity, '')::date,
        nullif(quotes.expiry, '')::date,
        nullif(meta.maturity, '')::date
    ) as maturity,
    coalesce(nullif(quotes.issuer, ''), nullif(meta.issuer, '')) as issuer,
    coalesce(nullif(quotes.isin, ''), nullif(meta.isin, '')) as isin,
    coalesce(
        quotes.coupon_pct,
        nullif(meta.coupon_pct, '')::numeric(12, 4)
    ) as coupon_pct,
    quotes.latest_close_price,
    quotes.latest_quote_ts
from quotes
full outer join meta
    on quotes.asset_class = meta.asset_class
    and quotes.symbol = meta.symbol
